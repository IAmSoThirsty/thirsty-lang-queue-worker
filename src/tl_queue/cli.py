"""The JSON-oriented queue CLI and bounded SQLite worker pool."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import sys

from .engine import MAX_WIRE, Engine, Invalid, NativeUnavailable, wire


def emit(row):
    sys.stdout.buffer.write(wire(row)+b"\n")
    sys.stdout.buffer.flush()


def work(app,args):
    # One dispatch at a time per lane. Fixed count prevents uncontrolled polling.
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for _ in range(args.rounds):
            outcomes=list(pool.map(app.work_once,[args.lease_ms]*args.workers))
            for row in outcomes:
                emit(row)
            if any(o["state"] in {"REFUSED","FAILED","UNKNOWN"} for o in outcomes):
                return 1
            if all(o["state"]=="IDLE" for o in outcomes):
                break
    return 0


def main(argv=None):
    p=argparse.ArgumentParser(prog="tl-queue",description="Governed local durable report queue.")
    p.add_argument("command",choices=("enqueue","work","status","events","dead","registration"))
    p.add_argument("--db",required=True)
    p.add_argument("--queue",required=True)
    p.add_argument("--role",required=True,choices=("submitter","worker","viewer"))
    p.add_argument("--grant-report",action="store_true",help="Explicit authority for the local report result.")
    p.add_argument("--job")
    p.add_argument("--workers",type=int,default=1)
    p.add_argument("--rounds",type=int,default=1)
    p.add_argument("--lease-ms",type=int,default=60000)
    p.add_argument("--runtime",default="thirsty",help="Trusted Thirsty-Lang 0.9.25 executable.")
    a=p.parse_args(argv)
    if not 1<=a.workers<=4 or not 1<=a.rounds<=32 or not 50<=a.lease_ms<=120000:
        p.error("workers must be 1..4, rounds 1..32, lease-ms 50..120000")
    if (a.command in ("status","events")) != (a.job is not None):
        p.error("--job is required only for status and events")
    try:
        app=Engine(a.db,a.queue,a.role,a.grant_report,runtime=a.runtime)
        if a.command=="registration":
            emit(app.gate.registration())
            return 0
        if a.command=="work":
            return work(app,a)
        if a.command=="enqueue":
            output,receipt=app.enqueue(sys.stdin.buffer.read(MAX_WIRE+1))
        else:
            output,receipt=app.inspect(a.command,a.job)
        emit({"result":output,"receipt":receipt})
        return 0 if receipt["effect_state"]=="COMMITTED" else 1
    except (Invalid,NativeUnavailable) as exc:
        emit({"error":str(exc)})
        return 2


if __name__=="__main__":
    raise SystemExit(main())
