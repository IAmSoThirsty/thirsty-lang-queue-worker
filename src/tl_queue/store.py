"""Transactional SQLite queues. There are no callbacks or external effects."""
from __future__ import annotations

import json
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path
from uuid import uuid4

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS jobs(
           id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE, queue TEXT NOT NULL,
           idem TEXT NOT NULL, request_hash TEXT NOT NULL, body TEXT NOT NULL,
           granted INTEGER NOT NULL CHECK (granted IN (0,1)), kind TEXT NOT NULL,
           state TEXT NOT NULL CHECK(state IN ('READY','RUNNING','RETRY','DONE','DENIED','DEAD')),
           ready_at INTEGER NOT NULL, priority INTEGER NOT NULL,
           attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
           backoff INTEGER NOT NULL, lease TEXT, lease_until INTEGER,
           processed INTEGER NOT NULL DEFAULT 0, total INTEGER NOT NULL DEFAULT 0,
           item_count INTEGER NOT NULL, last_reason TEXT, UNIQUE(queue,idem)
       )""",
    """CREATE TABLE IF NOT EXISTS dependencies(
           job TEXT NOT NULL REFERENCES jobs(id), prerequisite TEXT NOT NULL REFERENCES jobs(id),
           PRIMARY KEY(job,prerequisite)
       )""",
    """CREATE TABLE IF NOT EXISTS results(
           job TEXT PRIMARY KEY REFERENCES jobs(id), payload TEXT NOT NULL
       )""",
    """CREATE TABLE IF NOT EXISTS events(
           seq INTEGER PRIMARY KEY, job TEXT NOT NULL REFERENCES jobs(id),
           at_ms INTEGER NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL
       )""",
    "CREATE INDEX IF NOT EXISTS queue_ready ON jobs(queue,state,ready_at,priority,seq)",
    "CREATE INDEX IF NOT EXISTS queue_leases ON jobs(queue,state,lease_until)",
    "CREATE INDEX IF NOT EXISTS queue_events ON events(job,seq)",
)


def encoded(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


class QueueError(Exception):
    """A queue state conflict whose effects were not applied."""


class QueueUnknown(QueueError):
    """A commit returned an ambiguous outcome."""


class Store:
    def __init__(self, database):
        self.path = Path(database).expanduser().absolute()

    def _connect(self, read_only=False):
        location = self.path.as_uri() + "?mode=ro" if read_only else str(self.path)
        conn = sqlite3.connect(location, uri=read_only, timeout=2, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextmanager
    def _write(self):
        try:
            with closing(self._connect()) as c:
                c.execute("PRAGMA synchronous=FULL")
                c.execute("BEGIN IMMEDIATE")
                try:
                    for stmt in SCHEMA:
                        c.execute(stmt)
                    yield c
                except Exception:
                    c.execute("ROLLBACK")
                    raise
                try:
                    c.execute("COMMIT")
                except sqlite3.Error as exc:
                    raise QueueUnknown("commit_outcome_unknown") from exc
        except sqlite3.Error as exc:
            raise QueueError("store_unavailable") from exc

    @staticmethod
    def _event(c, job, now, kind, detail):
        c.execute("INSERT INTO events(job,at_ms,kind,detail) VALUES(?,?,?,?)", (job,now,kind,encoded(detail)))

    def enqueue(self, queue, spec, grant, digest, now):
        with self._write() as c:
            found = c.execute("SELECT id,request_hash FROM jobs WHERE queue=? AND idem=?",
                              (queue,spec["idempotency_key"])).fetchone()
            if found:
                if found["request_hash"] != digest:
                    raise QueueError("idempotency_conflict")
                return {"job_id":found["id"],"created":False}
            n = c.execute("SELECT COUNT(*) FROM jobs WHERE queue=?", (queue,)).fetchone()[0]
            if n >= 2048:
                raise QueueError("queue_capacity")
            for dep in spec["depends_on"]:
                if not c.execute("SELECT 1 FROM jobs WHERE id=? AND queue=?", (dep,queue)).fetchone():
                    raise QueueError("unknown_dependency")
            jid = uuid4().hex
            seq = c.execute("SELECT COALESCE(MAX(seq),0)+1 FROM jobs").fetchone()[0]
            due = now + spec["delay_ms"]
            c.execute("""INSERT INTO jobs(id,seq,queue,idem,request_hash,body,granted,kind,state,
                         ready_at,priority,max_attempts,backoff,item_count)
                         VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                      (jid,seq,queue,spec["idempotency_key"],digest,encoded(spec),int(grant),
                       spec["kind"],"READY",due,spec["priority"],spec["max_attempts"],
                       spec["backoff_ms"],len(spec["items"])))
            c.executemany("INSERT INTO dependencies VALUES(?,?)", [(jid, dep) for dep in spec["depends_on"]])
            self._event(c,jid,now,"enqueued",{"ready_at":due,"priority":spec["priority"]})
            return {"job_id":jid,"created":True}

    def _failure(self,c,job,now,reason):
        state = "DEAD" if job["attempt"] >= job["max_attempts"] else "RETRY"
        due = now if state == "DEAD" else now + min(60000, job["backoff"] * 2 ** (job["attempt"]-1))
        c.execute("""UPDATE jobs SET state=?,ready_at=?,last_reason=?,lease=NULL,lease_until=NULL WHERE id=?""",
                  (state,due,reason,job["id"]))
        self._event(c,job["id"],now,state.lower(),{"reason":reason,"attempt":job["attempt"],"ready_at":due})
        return state

    def claim(self, queue, now, lease_ms):
        # Polling an unused path must not create a database.
        if not self.path.exists():
            return None
        with self._write() as c:
            expired = c.execute("SELECT * FROM jobs WHERE queue=? AND state='RUNNING' AND lease_until<=?",(queue,now)).fetchall()
            for job in expired:
                self._failure(c,job,now,"lease_expired")
            # IDs may only depend on existing jobs; cyclic graphs cannot be admitted.
            while True:
                blocked = c.execute("""SELECT DISTINCT j.id FROM jobs j
                      JOIN dependencies d ON j.id=d.job JOIN jobs p ON d.prerequisite=p.id
                      WHERE j.queue=? AND j.state IN ('READY','RETRY') AND p.state IN ('DEAD','DENIED')
                      ORDER BY j.id""",(queue,)).fetchall()
                if not blocked:
                    break
                for job in blocked:
                    c.execute("UPDATE jobs SET state='DEAD',last_reason='dependency_failed' WHERE id=?",(job["id"],))
                    self._event(c,job["id"],now,"dead",{"reason":"dependency_failed"})
            job = c.execute("""SELECT j.* FROM jobs j
                WHERE queue=? AND state IN ('READY','RETRY') AND ready_at<=?
                AND NOT EXISTS(
                    SELECT 1 FROM dependencies d JOIN jobs p ON p.id=d.prerequisite
                    WHERE d.job=j.id AND p.state<>'DONE')
                ORDER BY priority DESC,ready_at,seq LIMIT 1""", (queue,now)).fetchone()
            if not job:
                return None
            lease = uuid4().hex
            c.execute("UPDATE jobs SET state='RUNNING',attempt=attempt+1,lease=?,lease_until=? WHERE id=?",
                      (lease,now+lease_ms,job["id"]))
            self._event(c,job["id"],now,"claimed",{"attempt":job["attempt"]+1})
            return {**dict(job),"state":"RUNNING","attempt":job["attempt"]+1,"lease":lease,"lease_until":now+lease_ms}

    def step(self, queue, job, now, lease_ms, decision, receipt):
        with self._write() as c:
            active = c.execute("SELECT * FROM jobs WHERE id=? AND queue=?",(job["id"],queue)).fetchone()
            if (not active or active["state"] != "RUNNING" or active["lease"] != job["lease"]
                    or active["lease_until"] <= now or active["processed"] != job["processed"]):
                return "STALE"
            branch = decision["decision"]
            if branch == "DENY":
                c.execute("UPDATE jobs SET state='DENIED',last_reason=?,lease=NULL,lease_until=NULL WHERE id=?",
                          (decision["reason"],job["id"]))
                self._event(c,job["id"],now,"denied",receipt)
                return "DENIED"
            if branch == "RETRY":
                self._event(c,job["id"],now,"execution_failure",receipt)
                return self._failure(c,active,now,decision["reason"])
            if branch != "APPLY":  # Fail closed on a malformed bridge response.
                raise QueueError("invalid_decision")
            done = active["processed"] + decision["count"]
            total = decision["total"]
            if active["processed"] >= done or done > active["item_count"]:
                raise QueueError("invalid_progress")
            if done == active["item_count"]:
                result = {"kind":active["kind"],"count":done,"sum":total}
                c.execute("INSERT INTO results VALUES(?,?)",(job["id"],encoded(result)))
                c.execute("""UPDATE jobs SET state='DONE',processed=?,total=?,last_reason=NULL,lease=NULL,lease_until=NULL
                          WHERE id=?""",(done,total,job["id"]))
                self._event(c,job["id"],now,"completed",{"processed":done,"total_items":done,"receipt":receipt})
                return "DONE"
            c.execute("UPDATE jobs SET processed=?,total=?,lease_until=? WHERE id=?",
                      (done,total,now+lease_ms,job["id"]))
            self._event(c,job["id"],now,"progress",{"processed":done,"total_items":active["item_count"],"receipt":receipt})
            return "RUNNING"

    def view(self,queue,job_id=None,details="status"):
        if not self.path.exists():
            return None if job_id else []
        try:
            with closing(self._connect(read_only=True)) as c:
                c.execute("BEGIN")
                if not c.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='jobs'").fetchone():
                    return None if job_id else []
                if details == "dead":
                    rows = c.execute("""SELECT id,state,attempt,last_reason FROM jobs WHERE queue=?
                                      AND state IN ('DEAD','DENIED') ORDER BY seq LIMIT 256""",(queue,))
                    return [dict(r) for r in rows]
                job = c.execute("""SELECT id,state,attempt,processed,item_count,ready_at,
                                  last_reason FROM jobs WHERE queue=? AND id=?""",(queue,job_id)).fetchone()
                if not job:
                    return None
                if details == "events":
                    return [{"seq":r["seq"],"at_ms":r["at_ms"],"event":r["kind"],"detail":json.loads(r["detail"])}
                            for r in c.execute("SELECT * FROM events WHERE job=? ORDER BY seq", (job_id,))]
                result = c.execute("SELECT payload FROM results WHERE job=?", (job_id,)).fetchone()
                return {**dict(job),"result":json.loads(result["payload"]) if result else None}
        except sqlite3.Error as exc:
            raise QueueError("store_unavailable") from exc
