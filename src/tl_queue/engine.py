"""Validate requests, obtain 0.9.25 decisions, then perform one scoped effect."""
from __future__ import annotations

import hashlib
import json
import re
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from .store import Store, QueueError, QueueUnknown, encoded

ROOT = Path(__file__).resolve().parent
VERSION = "0.1.0"
MAX_WIRE = 16384
REQUEST_SCHEMA = "TL-QUEUE-JOB-1"
QUEUE = re.compile(r"[a-z][a-z0-9-]{0,31}\Z",re.ASCII)
IDENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9:._-]{0,63}\Z",re.ASCII)
JOB = re.compile(r"[0-9a-f]{32}\Z",re.ASCII)
ROLES = frozenset(("submitter","worker","viewer"))
DENIALS = frozenset(("scope_mismatch","wrong_role","unsupported_operation",
                     "report_effect_not_granted","unsupported_job"))


class Invalid(ValueError):
    pass


class NativeUnavailable(Exception):
    pass


def valid(pattern, value):
    return isinstance(value,str) and pattern.fullmatch(value) is not None


def utc():
    return datetime.now(timezone.utc).isoformat()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def wire(data):
    return encoded(data).encode("ascii")


def uniq(pairs):
    result = {}
    for k,v in pairs:
        if k in result:
            raise ValueError("duplicate_field")
        result[k] = v
    return result


def refute_constant(_):
    raise ValueError("nonfinite")


def parse(raw):
    return json.loads(raw.decode("utf-8"),object_pairs_hook=uniq,parse_constant=refute_constant)


def integer(v, lo, hi):
    return type(v) is int and lo <= v <= hi


def validate(raw):
    if not raw or len(raw)>MAX_WIRE:
        raise Invalid("input_size")
    try:
        r = parse(raw)
        expect = {"schema","queue","kind","idempotency_key","items","priority","delay_ms",
                  "max_attempts","backoff_ms","fail_first","depends_on"}
        if (not isinstance(r,dict) or r.keys()!=expect or r["schema"]!=REQUEST_SCHEMA
                or not valid(QUEUE,r["queue"]) or r["kind"]!="report.sum"
                or not valid(IDENT,r["idempotency_key"]) or not isinstance(r["items"],list)
                or not 1<=len(r["items"])<=32 or not all(integer(v,-1000000,1000000) for v in r["items"])
                or not integer(r["priority"],0,100) or not integer(r["delay_ms"],0,604800000)
                or not integer(r["max_attempts"],1,5) or not integer(r["backoff_ms"],1,60000)
                or not integer(r["fail_first"],0,5) or not isinstance(r["depends_on"],list)
                or len(r["depends_on"])>8 or not all(valid(JOB,x) for x in r["depends_on"])
                or len(set(r["depends_on"]))!=len(r["depends_on"])):
            raise ValueError
        return r
    except (ValueError,TypeError,RecursionError) as exc:
        raise Invalid("invalid_job") from exc


class Gate:
    def __init__(self,runtime="thirsty"):
        binary = shutil.which(str(runtime))
        if not binary:
            raise NativeUnavailable("runtime_missing")
        self.exe = str(Path(binary).absolute())
        try:
            p = subprocess.run([self.exe,"--version"],capture_output=True,check=False,timeout=40)
        except (OSError,subprocess.TimeoutExpired) as exc:
            raise NativeUnavailable("runtime_unavailable") from exc
        if p.returncode or p.stderr or p.stdout != b"Thirsty-Lang 0.9.25\n":
            raise NativeUnavailable("runtime_version_mismatch")
        self.adapter_hash = sha(wire({f:sha((ROOT/f).read_bytes()) for f in
                                    ("engine.py","cli.py","store.py","policy.thirsty")}))
        self.policy_hash = sha((ROOT/"policy.tarl").read_bytes())

    def decide(self,facts,authority):
        try:
            p = subprocess.run([self.exe,"run","--policy",str(ROOT/"policy.tarl"),"--authority",authority,
                    "--max-stdin-bytes","4096","--max-stdout-bytes","512","--max-steps","10000",
                    str(ROOT/"policy.thirsty")],input=wire(facts)+b"\n",capture_output=True,check=False,timeout=40)
            if p.returncode or p.stderr or not p.stdout:
                raise ValueError
            r = parse(p.stdout)
            if not isinstance(r,dict) or "decision" not in r or "reason" not in r:
                raise ValueError
            op,decision,reason = facts["op"],r["decision"],r["reason"]
            if (r.keys()=={"decision","reason"}
                    and ((decision=="ALLOW" and reason=="scoped" and op!="step")
                         or (decision=="DENY" and reason in DENIALS)
                         or (decision=="RETRY" and reason=="fixture_transient" and op=="step"))):
                return r
            if (r.keys()=={"decision","reason","total","count"} and op=="step"
                    and decision=="APPLY" and reason=="scoped_report_step"
                    and integer(r["count"],1,4) and r["count"]==len(facts["items"])
                    and integer(r["total"],-32000000,32000000)):
                return r
            raise ValueError
        except (OSError,ValueError,TypeError,RecursionError,subprocess.TimeoutExpired) as exc:
            raise NativeUnavailable("authorization_unavailable") from exc

    def registration(self):
        return {"schema":"HAP-1","adapter_id":"tl-queue","adapter_version":VERSION,
                "host_profile":"linux-local-sqlite","owner":"Thirsty's Projects LLC",
                "adapter_sha256":self.adapter_hash,"declared_capabilities":[
                    {"capability_id":f"queue.{op}","action":op,
                     "resource_selector":"queue://<approved-queue>/<job-or-namespace>",
                     "input_schema_ref":"contracts/queue.md#requests","output_schema_ref":"contracts/queue.md#results",
                     "max_bytes":MAX_WIRE,"timeout_ms":45000,"effect_class":"read" if op=="inspect" else "write"}
                    for op in ("enqueue","claim","inspect","step")]}


class Engine:
    def __init__(self,database,queue,role,grant=False,runtime="thirsty",clock=None):
        if not valid(QUEUE,queue) or role not in ROLES or type(grant) is not bool:
            raise Invalid("invalid_launch_authority")
        self.queue = queue
        self.role = role
        self.grant = grant
        self.store = Store(database)
        self.gate = Gate(runtime)
        self.clock = clock if clock is not None else (lambda: time.time_ns()//1000000)
        self.authority = f"local:{role}:{queue}:report-{'granted' if grant else 'not-granted'}"

    def _facts(self,op,requested,**more):
        return {"op":op,"scope":self.queue,"requested":requested,"role":self.role,**more}

    def _receipt(self,op,resource,data,allowed,reason,effect,output=None,audit_ref=None):
        r={"schema":"HAP-1","request_id":uuid4().hex,"adapter_id":"tl-queue",
           "capability_id":f"queue.{op}","action":op,"canonical_resource":resource,
           "authority_ref":self.authority,"adapter_sha256":self.gate.adapter_hash,
           "input_sha256":sha(data),"policy_sha256":self.gate.policy_hash,"verdict":"ALLOW" if allowed else "DENY",
           "reason_code":reason,"decided_at_utc":utc(),"effect_state":effect,"audit_ref":audit_ref}
        if output is not None:
            r["output_sha256"]=sha(wire(output))
        return r

    def _authorize(self,facts):
        try:
            return self.gate.decide(facts,self.authority)
        except NativeUnavailable as exc:
            return {"decision":"DENY","reason":str(exc)}

    def _call(self,op,queue,data,suffix,execute):
        resource = f"queue://{queue}/{suffix}"
        d = self._authorize(self._facts(op,queue))
        if d["decision"]!="ALLOW":
            return None,self._receipt(op,resource,data,False,d["reason"],"NOT_EXECUTED")
        try:
            out = execute()
        except QueueUnknown as exc:
            return None,self._receipt(op,resource,data,True,str(exc),"UNKNOWN")
        except QueueError as exc:
            return None,self._receipt(op,resource,data,True,str(exc),"FAILED")
        return out,self._receipt(op,resource,data,True,"scoped","COMMITTED",out)

    def enqueue(self,raw):
        spec = validate(raw)
        # Same logical job cannot be re-used with a changed disclosure/effect grant.
        fingerprint = sha(wire({"job":spec,"grant_report":self.grant}))
        return self._call("enqueue",spec["queue"],raw,"enqueue",
                          lambda: self.store.enqueue(self.queue,spec,self.grant,fingerprint,self.clock()))

    def inspect(self,details,job_id=None):
        if details not in ("status","events","dead") or (details!="dead" and not valid(JOB,job_id)):
            raise Invalid("invalid_inspection")
        return self._call("inspect",self.queue,wire({"detail":details,"job_id":job_id}),job_id or "quarantine",
                          lambda: self.store.view(self.queue,job_id,details))

    def work_once(self,lease_ms):
        if not integer(lease_ms,50,120000):
            raise Invalid("invalid_lease")
        job,claim_receipt=self._call("claim",self.queue,wire({"lease_ms":lease_ms}),"claim",
                                    lambda: self.store.claim(self.queue,self.clock(),lease_ms))
        if job is None:
            return {"job_id":None,"state":"IDLE" if claim_receipt["effect_state"]=="COMMITTED" else "REFUSED",
                    "receipt":claim_receipt}
        # Claim metadata may disclose no lease token, body, or result to the caller.
        resource = f"queue://{self.queue}/{job['id']}"
        try:
            raw = job["body"].encode()
            spec = validate(raw)
            if (sha(wire({"job":spec,"grant_report":bool(job["granted"])}))!=job["request_hash"]
                    or spec["queue"] != self.queue or spec["kind"] != job["kind"]
                    or len(spec["items"]) != job["item_count"]):
                raise Invalid("stored_job_mismatch")
        except (Invalid,ValueError,AttributeError,TypeError):
            return {"job_id":job["id"],"state":"REFUSED","reason":"stored_job_mismatch"}
        for _ in range(8):  # Validation allows at most 32 items, four items per native step.
            facts=self._facts("step",spec["queue"],submit_grant=bool(job["granted"]),worker_grant=self.grant,
                              job_kind=spec["kind"],attempt=job["attempt"],fail_first=spec["fail_first"],
                              total=job["total"],items=spec["items"][job["processed"]:job["processed"]+4])
            d=self._authorize(facts)
            allow=d["decision"] in {"APPLY","RETRY"}
            effect=("COMMITTED" if d["decision"]=="APPLY" else "FAILED" if allow else "NOT_EXECUTED")
            receipt=self._receipt("step",resource,wire(facts),allow,d["reason"],effect,
                                  output=d if effect=="COMMITTED" else None,
                                  audit_ref=f"sqlite:{self.queue}:{job['id']}:events")
            # A broken guest is not an affirmative denial or permission to mutate job contents.
            # Leave the lease for the next authorized poll to recover.
            if d["reason"]=="authorization_unavailable":
                return {"job_id":job["id"],"state":"REFUSED","receipt":receipt}
            try:
                state=self.store.step(self.queue,job,self.clock(),lease_ms,d,receipt)
            except QueueUnknown as exc:
                return {"job_id":job["id"],"state":"UNKNOWN","reason":str(exc)}
            except QueueError as exc:
                return {"job_id":job["id"],"state":"FAILED","reason":str(exc)}
            if state=="STALE":
                return {"job_id":job["id"],"state":"STALE","reason":"lease_or_progress_changed"}
            if state!="RUNNING":
                return {"job_id":job["id"],"state":state,"receipt":receipt}
            job["processed"]+=d["count"]
            job["total"]=d["total"]
        return {"job_id":job["id"],"state":"REFUSED","reason":"work_limit"}
