# Thirsty-Lang Queue Worker

`tl-queue` runs a durable local queue for bounded report jobs. Thirsty-Lang
0.9.25 authorizes submission, claim, inspection and each work step, and computes
the report sum. Python validates the input contract and supplies the queue and
runtime bridge. SQLite persists jobs, claim leases, progress, retries and
results transactionally. Jobs cannot execute shell commands, contact services,
send messages, load plugins or choose output paths.

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install .
tl-queue enqueue --db reports.db --queue reports --role submitter --grant-report < fixtures/report.json
tl-queue work --db reports.db --queue reports --role worker --grant-report
```

The first command prints a job ID. The second produces its report. Inspect it
with `tl-queue status --db reports.db --queue reports --role viewer --job JOB_ID`.
The fixture has five numbers and a sum of 50. `events` shows intermediate and
final progress; `dead` lists exhausted, dependency-failed and denied jobs.
The worker executes bounded rounds (up to 32) with up to four local lanes; it
exits when idle. Invoke another round after a delayed job or retry is due.

Submission and the worker must both explicitly grant the report effect. Queue
scope and role are fixed by the trusted CLI operator, not the submitted JSON.
A refused effect produces no report. Expired claims may be recovered after a
restart. The stored checkpoint prevents repeating progress, stale claims
cannot commit, and the result table accepts at most one result per job.
Submission idempotency keys also prevent duplicate jobs.

Redis, RabbitMQ, calendar/cron recurrence, and distributed durability are not
included in this reference. Their original planned scope is tracked as open in
the [ledger](feature-ledger.json). The verified concurrency claim is local
SQLite on Linux. Read the [contract](contracts/queue.md) for job fields,
priority order, backoff and delivery semantics, and the [evidence](evidence/)
for the tests that actually ran.

MIT. The published Thirsty-Lang wheel and its own license are separate.
