"""Local on-disk integration tests, including real process loss and reopening."""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from jsonschema import Draft202012Validator, FormatChecker

from tl_queue import engine
from tl_queue.engine import Engine, Invalid, wire

ROOT = Path(__file__).resolve().parents[1]
CMD = ([str(Path(sys.executable).parent/"tl-queue")] if os.environ.get("QUEUE_INSTALLED")
       else [sys.executable,"-m","tl_queue.cli"])
SCHEMA=json.loads((ROOT/"contracts/host-adapter.schema.json").read_text())


def validate_hap(value,kind="receipt"):
    Draft202012Validator({"$defs":SCHEMA["$defs"],"$ref":f"#/$defs/{kind}"},format_checker=FormatChecker()).validate(value)


def spec(key="sample",**patches):
    return wire({"schema":"TL-QUEUE-JOB-1","queue":"reports","kind":"report.sum",
                 "idempotency_key":key,"items":[1],"priority":1,"delay_ms":0,"max_attempts":3,
                 "backoff_ms":20,"fail_first":0,"depends_on":[],**patches})


class Verify(unittest.TestCase):
    def setUp(self):
        self.workspace=tempfile.TemporaryDirectory()
        self.addCleanup(self.workspace.cleanup)
        self.db=Path(self.workspace.name,"queue.db")
        self.now=1000

    def app(self,role,grant=True,queue="reports"):
        return Engine(self.db,queue,role,grant,clock=lambda:self.now)

    def command(self,command,role,args=(),grant=True):
        return [*CMD,command,"--db",str(self.db),"--queue","reports","--role",role,
                *(["--grant-report"] if grant else []),*args]

    def cli(self,command,role,*,data=b"",args=(),grant=True,code=0):
        result=subprocess.run(self.command(command,role,args,grant),input=data,check=False,
                              capture_output=True,timeout=180)
        self.assertEqual(result.returncode,code,result.stdout+result.stderr)
        self.assertEqual(result.stderr,b"")
        return [json.loads(line) for line in result.stdout.splitlines()]

    def enqueue(self,submitter,key,**params):
        result,receipt=submitter.enqueue(spec(key,**params))
        self.assertEqual(receipt["effect_state"],"COMMITTED",receipt)
        self.assertTrue(result["created"])
        return result["job_id"]

    def query(self,sql,args=()):
        with sqlite3.connect(self.db) as c:
            return c.execute(sql,args).fetchall()

    def test_01_cli_end_to_end(self):
        validate_hap(self.cli("registration","viewer")[0],"register")
        row=self.cli("enqueue","submitter",data=(ROOT/"fixtures/report.json").read_bytes())[0]
        validate_hap(row["receipt"])
        job=row["result"]["job_id"]
        row=self.cli("work","worker")[0]
        self.assertEqual((row["job_id"],row["state"]),(job,"DONE"))
        validate_hap(row["receipt"])
        status=self.cli("status","viewer",args=("--job",job))[0]["result"]
        self.assertEqual(status["result"],{"kind":"report.sum","count":5,"sum":50})
        self.assertEqual(status["processed"],5)
        events=self.cli("events","viewer",args=("--job",job))[0]["result"]
        self.assertEqual([e["event"] for e in events],["enqueued","claimed","progress","completed"])
        for e in events[2:]:
            validate_hap(e["detail"]["receipt"])

    def test_02_validation_and_scope_no_database_effect(self):
        app=self.app("submitter")
        for invalid in (b"{",b" "*16385,spec(items=[True]),spec(kind="shell"),spec(delay_ms=-1),
                        spec().replace(b'"priority":',b'"priority":0,"priority":'),
                        spec().replace(b'"priority":1',b'"priority":1,"grant_report":true')):
            with self.assertRaises(Invalid):
                app.enqueue(invalid)
        _,other=app.enqueue(spec(queue="different"))
        self.assertEqual(other["reason_code"],"scope_mismatch")
        wrong=self.app("viewer")
        _,receipt=wrong.enqueue(spec())
        self.assertEqual(receipt["effect_state"],"NOT_EXECUTED")
        self.assertFalse(self.db.exists())

    def test_03_deny_both_grants_and_no_result(self):
        absent=self.app("submitter",False)
        authorized=self.app("submitter")
        first=self.enqueue(absent,"first")
        second=self.enqueue(authorized,"second")
        for grant,job in ((True,first),(False,second)):
            row=self.app("worker",grant).work_once(60000)
            self.assertEqual((row["job_id"],row["state"]),(job,"DENIED"))
            self.assertEqual(row["receipt"]["effect_state"],"NOT_EXECUTED")
            validate_hap(row["receipt"])
        self.assertEqual(self.query("SELECT COUNT(*) FROM results"),[(0,)])
        dead=self.cli("dead","viewer")[0]["result"]
        self.assertEqual([r["state"] for r in dead],["DENIED","DENIED"])

    def test_04_priority_delay_and_dependencies(self):
        s=self.app("submitter")
        worker=self.app("worker")
        first=self.enqueue(s,"prerequisite",priority=1)
        child=self.enqueue(s,"dependent",priority=99,depends_on=[first])
        mid=self.enqueue(s,"other",priority=10)
        future=self.enqueue(s,"scheduled",priority=100,delay_ms=250)
        for expected in (mid,first,child):
            actual=worker.work_once(60000)
            self.assertEqual((actual["job_id"],actual["state"]),(expected,"DONE"))
        self.now=1249
        self.assertEqual(worker.work_once(60000)["state"],"IDLE")
        self.now=1250
        self.assertEqual(worker.work_once(60000)["job_id"],future)

    def test_05_bounded_backoff_and_dead_letter(self):
        s=self.app("submitter")
        worker=self.app("worker")
        job=self.enqueue(s,"transient",fail_first=3,max_attempts=3,backoff_ms=10)
        self.assertEqual(worker.work_once(60000)["state"],"RETRY")
        self.assertEqual(self.query("SELECT ready_at,attempt FROM jobs"),[(1010,1)])
        self.now=1009
        self.assertEqual(worker.work_once(60000)["state"],"IDLE")
        self.now=1010
        self.assertEqual(worker.work_once(60000)["state"],"RETRY")
        self.assertEqual(self.query("SELECT ready_at,attempt FROM jobs"),[(1030,2)])
        self.now=1030
        self.assertEqual(worker.work_once(60000)["state"],"DEAD")
        self.assertEqual(self.query("SELECT state,attempt,last_reason FROM jobs WHERE id=?",(job,)),[("DEAD",3,"fixture_transient")])
        self.assertEqual(self.query("SELECT COUNT(*) FROM results"),[(0,)])

    def test_06_retry_recovery_and_dependency_quarantine(self):
        s=self.app("submitter")
        worker=self.app("worker")
        root=self.enqueue(s,"one-failure",fail_first=1,max_attempts=2)
        denied=self.enqueue(self.app("submitter",False),"no-grant")
        child=self.enqueue(s,"child",depends_on=[denied],priority=100)
        self.assertEqual(worker.work_once(60000)["state"],"RETRY")
        self.assertEqual(worker.work_once(60000)["state"],"DENIED")
        self.assertEqual(worker.work_once(60000)["state"],"IDLE")
        self.assertEqual(self.query("SELECT last_reason FROM jobs WHERE id=?",(child,)),[("dependency_failed",)])
        self.now+=20
        done=worker.work_once(60000)
        self.assertEqual((done["job_id"],done["state"]),(root,"DONE"))
        self.assertEqual(self.query("SELECT COUNT(*) FROM results"),[(1,)])

    def test_07_live_process_crash_recovery_and_stale_claim(self):
        row=self.cli("enqueue","submitter",data=spec("crash",items=list(range(1,33)),backoff_ms=5))[0]
        jid=row["result"]["job_id"]
        proc=subprocess.Popen(self.command("work","worker",("--lease-ms","120000")),stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
        try:
            deadline=time.monotonic()+80
            while time.monotonic()<deadline:
                current=self.query("SELECT state,lease_until,processed FROM jobs WHERE id=?",(jid,))[0]
                if current[0]=="RUNNING" and 4<=current[2]<32:
                    break
                if proc.poll() is not None:
                    self.fail(f"worker exited before checkpoint: {current}")
                time.sleep(0.03)
            else:
                self.fail("no durable partial checkpoint")
            os.killpg(proc.pid,signal.SIGKILL)
            self.assertEqual(proc.wait(10),-signal.SIGKILL)
        finally:
            if proc.poll() is None:
                os.killpg(proc.pid,signal.SIGKILL)
                proc.wait(10)
        with sqlite3.connect(self.db) as c:
            c.row_factory=sqlite3.Row
            stale=dict(c.execute("SELECT * FROM jobs WHERE id=?",(jid,)).fetchone())
        self.assertGreaterEqual(stale["processed"],4)
        self.assertLess(stale["processed"],32)
        self.assertEqual(self.query("SELECT COUNT(*) FROM results"),[(0,)])
        self.now=stale["lease_until"]
        next_worker=self.app("worker")
        self.assertEqual(next_worker.work_once(60000)["state"],"IDLE")
        self.now+=5
        self.assertEqual(next_worker.work_once(60000)["state"],"DONE")
        self.assertEqual(next_worker.store.step("reports",stale,self.now,60000,
                                                {"decision":"APPLY","count":4,"total":0},{}),"STALE")
        self.assertEqual(self.query("SELECT attempt,processed FROM jobs WHERE id=?",(jid,)),[(2,32)])
        self.assertEqual([json.loads(x[0]) for x in self.query("SELECT payload FROM results")],
                         [{"kind":"report.sum","count":32,"sum":528}])
        self.assertEqual(self.query("SELECT COUNT(*) FROM events WHERE kind='completed'"),[(1,)])

    def test_08_duplicate_submission_and_two_lanes(self):
        sub=self.app("submitter")
        jid=self.enqueue(sub,"duplicate")
        duplicate,repeat=sub.enqueue(spec("duplicate"))
        self.assertEqual(duplicate,{"created":False,"job_id":jid})
        self.assertEqual(repeat["effect_state"],"COMMITTED")
        _,conflict=sub.enqueue(spec("duplicate",items=[7]))
        self.assertEqual(conflict["reason_code"],"idempotency_conflict")
        rows=self.cli("work","worker",args=("--workers","2"))
        self.assertCountEqual([r["state"] for r in rows],["DONE","IDLE"])
        self.assertEqual(self.query("SELECT COUNT(*) FROM results"),[(1,)])

    def test_09_atomic_result_rollback(self):
        sub=self.app("submitter")
        jid=self.enqueue(sub,"atomic")
        self.query("CREATE TRIGGER fixture_abort BEFORE INSERT ON results BEGIN SELECT RAISE(ABORT,'fixture'); END")
        row=self.app("worker").work_once(60000)
        self.assertEqual(row["state"],"FAILED")
        self.assertEqual(self.query("SELECT state,processed FROM jobs WHERE id=?",(jid,)),[("RUNNING",0)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM results"),[(0,)])
        self.assertEqual(self.query("SELECT COUNT(*) FROM events WHERE kind='completed'"),[(0,)])

    def test_10_native_tarl_denied_before_effects(self):
        root=Path(self.workspace.name)
        for name in ("policy.thirsty","policy.tarl","engine.py","cli.py","store.py"):
            shutil.copyfile(engine.ROOT/name,root/name)
        (root/"policy.tarl").write_text("when true => DENY\n")
        with patch.object(engine,"ROOT",root):
            out,receipt=self.app("submitter").enqueue(spec())
        self.assertIsNone(out)
        self.assertEqual(receipt["reason_code"],"authorization_unavailable")
        self.assertFalse(self.db.exists())


if __name__=="__main__":
    unittest.main(verbosity=2)
