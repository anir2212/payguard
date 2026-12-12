# Injected deadlock in the case consumer: pre-registered protocol

Committed alone, before any scored run under it. The author chose this scenario and every setting below
after seeing both the 11 December failed load run and the post-fix re-verification, and after writing the
fix this check exists to test. That is the obvious bias here, and it is why the "inconclusive" verdict in
this file is defined before any run rather than after one.

## Why this check exists

The 11 December load run failed because a PostgreSQL deadlock (SQLSTATE **40P01**) propagated out of
`case_stream.main`, which had no exception handling, and ended an unsupervised process. 285 authorization
events then went unconsumed. `b0d4365` added a batch retry on SQLSTATE 40001/40P01, and `dc44697` added
restart policies.

The post-fix re-verification (`bench/case_store_load/postfix_2026-12-11.json`) lost **no** events —
18,000 of 18,000 — but **it did not demonstrate the fix**. The consumer's own log was empty, so no
retryable conflict ever reached it. The one deadlock that run recorded came from `pg_stat_database`, which
counts the whole database, and with the consumer silent it most plausibly came from the concurrent
analyst phase. A clean result obtained because the fault never arrived proves nothing about the repair.

So the repaired path is still **unexercised**. This check stops waiting for a deadlock and **causes** one,
in the consumer specifically.

## Question

When the case consumer is made the victim of a genuine PostgreSQL deadlock while consuming, does it
retry, keep every event, and stay alive?

## What this is explicitly not

- **Not a load or capacity check.** The workload is deliberately small; the subject is one fault, not
  throughput. No rate, latency or capacity claim may be drawn from it.
- **Not a test of the supervision change.** `dc44697` restarts a dead process; this check asserts the
  consumer never dies at all. Supervision is tested by killing the process, which is a different check.
- **Not a claim of exactly-once delivery.** At-least-once plus idempotent `observe` is the design, and a
  retry re-storing already-stored rows is expected and correct.

## Set-up

Reuses the repository's own disposable `p09load` Compose project and host processes, as the load protocol
specifies, or an equivalently isolated disposable PostgreSQL carrying the case schema. **The everyday
PostgreSQL on port 5432 is never touched.** Free disk is recorded at the start; the run aborts if free
disk reaches **8.5 GiB**, above the 8 GiB workspace floor, and nothing is ever deleted to make room.

The consumer runs from committed source with its retry logging enabled, and its **stderr is captured to a
file**, because that log is the primary evidence in this check and an uncaptured log is what made the
previous run inconclusive.

## The injection

A real lock cycle, not a simulated exception. A separate injector session deliberately contends with the
consumer's own transaction on the case store so that PostgreSQL detects a cycle and chooses a victim:

1. The injector opens a transaction and takes a row lock the consumer's next batch will need.
2. The consumer's batch, already holding a lock the injector will then request, blocks.
3. The injector requests that second lock, completing the cycle. PostgreSQL raises **40P01** and kills one
   of the two sessions.

The injector must be able to run repeatedly until the **consumer** is the chosen victim, because the
victim selection is PostgreSQL's, not ours. Attempts in which the injector is the victim are recorded and
retried; they are not failures and they are not evidence either way.

## Pass criteria (all must hold)

- **I1 — the consumer was genuinely the victim.** Its own captured log records a retryable conflict with
  SQLSTATE 40P01 (or 40001). A `pg_stat_database` counter alone is **not** sufficient: it is database-wide
  and cannot attribute the deadlock to any client.
- **I2 — the retry actually fired and succeeded.** The log shows the batch retried and then succeeding on
  an attempt later than the first.
- **I3 — nothing was lost.** Every acknowledged authorization in the run has exactly one case-store event
  row: zero missing, zero orphaned, zero duplicated.
- **I4 — the consumer survived.** Its process id is unchanged from before the injection to after, so it
  neither died nor was restarted by anything.
- **I5 — cleanup.** The injector's transactions are closed, no disposable path or port is left behind, and
  free disk is recorded again.

## Verdicts

- **pass** — I1 through I5 all hold.
- **fail** — any criterion does not hold once I1 is satisfied. In particular, if the consumer is made the
  victim and then dies, or loses an event, that is a failure of the fix and is reported as one.
- **inconclusive** — **I1 could not be achieved**: no amount of injection made the consumer the deadlock
  victim. This is **not** a pass. It means the check could not put the fault where it needed to be, and
  the repaired path remains unexercised, exactly as before.

The inconclusive verdict is the whole reason this protocol is written down in advance. The previous run
produced a clean, green-looking result that said nothing, and the temptation to bank that as proof is
precisely what a pre-registered rule is for.

## When a run is invalid rather than failed

The database or consumer fails to start; the consumer's log cannot be captured; the evidence file for the
label already exists; or free disk reaches 8.5 GiB. Invalid attempts are saved under their own label and
may be retried without changing any criterion in this file.

## Runs

The **first attempt that reaches a scored verdict** — pass, fail or inconclusive — **is the result**. It
is not repeated to obtain a different one. Injector attempts in which the injector itself was the victim
are not scored verdicts and may be repeated; the count of such attempts is recorded.

## Limits that apply whatever the outcome

One laptop, one disposable database, synthetic authorizations. A pass shows that one induced deadlock was
absorbed without loss; it does not establish behaviour under many concurrent conflicts, under a conflict
that outlives the attempt budget, or under a non-retryable fault, and it says nothing about alerting or
about bounding a crash loop, none of which exist.
