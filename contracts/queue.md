# TL-QUEUE-JOB-1 reference contract

The SQLite path, queue name, role, runtime path and report grant come from a
trusted local operator or supervisor. The fixture supplies no authentication
layer for untrusted subprocess operators or direct database writers. Secure
the database and choose an isolated runtime in the calling environment.

## Requests

`enqueue` reads one UTF-8 JSON object (at most 16384 bytes) on stdin. All fields
below are required; unknown or duplicate fields are invalid. An invalid job
never launches a policy execution or touches the database.

| Field | Rule |
| --- | --- |
| schema | TL-QUEUE-JOB-1 |
| queue | 1–32 lowercase ASCII letters, digits or hyphens; first is a letter |
| kind | report.sum |
| idempotency_key | 1–64 ASCII letters/digits/colon/period/underscore/hyphen, first alphanumeric |
| items | 1–32 integers, each between −1,000,000 and +1,000,000 |
| priority | integer 0–100; higher runs first |
| delay_ms | integer 0–604800000, relative to submission |
| max_attempts | integer 1–5 including first claim |
| backoff_ms | base interval 1–60000 |
| fail_first | integer 0–5, fixture-only transient failure for the first N attempts |
| depends_on | up to eight distinct existing job IDs in the same queue |

Eligible jobs have reached their scheduled/retry time and their dependencies
are all completed. Ordering is priority descending, eligible time ascending,
then insertion sequence ascending. A job may depend only on existing jobs,
so cycle creation is refused. A denied or dead dependency causes the dependent
to be quarantined on a subsequent authorized claim.
A queue is bounded to 2048 job rows. Idempotency persists for the lifetime of
the database; don't reuse an old key with different inputs or a different
submission grant. Each resumed attempt continues from the durable checkpoint.
This reference does not automatically prune history.

Roles: submitter may enqueue; worker may claim; viewer may inspect; scope
must match. Enqueue does not implicitly grant a report effect. The effect is
permitted only if the enqueue operator and worker explicitly granted it.
The host validates the artifact generated at each native step before applying
it. Native rules calculate increments for up to four items in one step. The
handler selection is closed to report.sum; there is no ambient job interpreter.
If the guest is unavailable midway, no step or report is written. The worker
leaves its lease intact for normal expiry and recovery.

## Results

The CLI emits JSON. Enqueue and view return a result and an HAP-1 receipt.
Work emits one line per worker claim outcome, with DONE, RETRY, DENIED, DEAD,
STALE, IDLE, REFUSED, FAILED or UNKNOWN. No job value or claim token is put in
runtime proofs; viewer status returns the sole report if it exists. A
successful report contains its kind, input count and sum. The durable event
stream records claims, failed attempts, delays, intermediate progress and
completion, and binds each executed/denied native job step to its receipt.
Malformed input/startup error exits 2 and a rejected operation, unknown
outcome, or adapter error exits 1. Observed job states (including DENIED and
DEAD) are scheduler outcomes, not CLI process failures.

## Delivery semantics

Claims use a bound lease and compare the expected previous checkpoint before
writing progress. An expired lease is handled as a fault; retries wait
`min(60000, backoff_ms * 2**(attempt-1))` milliseconds. An exhausted job moves
to DEAD. Progress writes renew a claim up to the configured lease duration.
Set leases longer than the runtime's bounded guest timeout for normal work.

Several workers can claim the same logical job over multiple attempts.
The single local SQLite database nevertheless commits at most one result;
status, final progress, result and its completion receipt are one transaction.
This does not promise singleton execution or exactly-once external effects;
this reference has **no external job effects**. The injected fault path and
real process-crash test verify retry and restart without requiring external
services. A reported unknown outcome should be reconciled by job ID rather
than blindly resubmitted under a different key.
