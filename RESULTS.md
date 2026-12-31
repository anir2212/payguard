# PayGuard measured results

## Dead-letter path on a real Kafka broker, 24 December 2026 — first scored run passed

The [protocol](docs/DLQ_BROKER_CHECK_PROTOCOL.md) was committed **alone** in the private source repository at `06d973e` (SHA-256 `d18b4644375aeb5d81cbf79b3025cc237bd851637a41753d63b55781e8069a99`) before the checker existed. The checker and its 10 unit tests were committed there at `154728a` before any broker run (in this public repository all three arrive in one commit), and the scored run ran from that commit with a clean tracked tree. Evidence: [`bench/dlq_broker/first_2026-12-24.json`](bench/dlq_broker/first_2026-12-24.json). This was the first and only scored run: **pass, D1–D7 all held**. The same author wrote the code, the protocol and the checker.

The real `feature_stream` and `case_stream` consumers ran from the `payguard-score:local` image against Kafka 3.9.1, Redis and PostgreSQL in a disposable Compose project (`p09dlq`, fresh volumes, removed afterwards). All records used one key, so they landed on one partition (partition 3, offsets 0–5).

| Criterion | Measured |
|---|---|
| D1 topic created by the stack | `kafka-init` exited 0; the broker reported `payguard.authorization.dlq` with 1 partition and `retention.ms=-1` |
| D2 every malformed record copied | 4 records: the non-JSON record and the invalid JSON record, each copied once by each consumer. Values and keys byte-equal; headers named the original topic, partition and offset. Error classes: `JSONDecodeError` for both on the first; `ValidationError` (feature consumer) and `KeyError` (case consumer) on the second |
| D3 both moved on | Both groups committed past the valid event after it in 2.7 s; the case store held both valid events and no malformed one |
| D4 counters | Each consumer's endpoint, scraped directly, reported `payguard_dead_letter_records_total` 2 and `payguard_dead_letter_write_failures_total` 0 |
| D5 halt without commit | With the topic deleted, both consumers logged `HALT` naming offset 4 with `_MSG_TIMED_OUT`, restarted 4 times each in 62.6 s, and both groups' committed offsets stayed at exactly 4. The valid event behind it was not stored |
| D6 recovery | 4.4 s after the topic was recreated with `make topics`'s command, each consumer had copied the record once, both groups had committed past the next valid event, and the case store held it. No duplicate copy occurred in this run |
| D7 no payload or key in logs | No sentinel from any malformed payload or from the key appeared in either consumer's log |

This complements the 23 December opt-in tests below, which drive `store_batch` and the commit directly: here the packaged consumers' own `main` loops, Compose's `kafka-init` and the restart policy ran. The protocol's background says no broker had yet received a dead-letter record; it was written in the source repository without knowledge of those tests, which had already sent one to a test topic. The protocol is left unchanged because it is frozen.

**What this establishes.** On one broker, the dead-letter write is acknowledged before the commit, the copy keeps the original bytes and position, a missing topic halts each consumer without committing or skipping, and Compose's restart policy brings it back to finish once the topic exists.

**Limits.** Replication factor 1, so `acks=all` meant one replica. A handful of records, no load. The halt was caused by deleting the topic, which is one way for the write to fail; a slow or partitioned broker was not tested. The counters were read from each consumer's endpoint, not through a Prometheus server, and no alert rule exists. The topic still has no reader or replay tool. Store errors are not dead-lettered by design and were not exercised.

## Stored timestamp migration, narrower date errors and dead-letter broker tests, 23 December 2026 — local checks only

Correctness changes and opt-in tests; no new load measurement. `_sortable` now clamps the two year-boundary overflow cases to `0001-01-01T00:00:00.000000Z` and `9999-12-31T23:59:59.999999Z` instead of keeping raw text, so they sort before and after ordinary rows. Opening a store runs a one-time, recorded migration (`case_store_migrations`) that rewrites older `events.event_at` and `cases.created_at` values to the same fixed-width form. The Kotlin API no longer maps every `DateTimeParseException` to 400: only the settlement `date` query value is parsed as caller input (missing, blank or malformed gives 400), and any other date-parse failure stays a 500.

`uv run --no-sync ruff check src tests` passed. `pytest -q tests` without a database: 165 passed and 7 skipped before, 167 passed and 10 skipped after (one more opt-in PostgreSQL test and two opt-in broker tests). With a disposable PostgreSQL 16 container (`PAYGUARD_TEST_PG_DSN`), the `postgres` extra and the broker below (`PAYGUARD_TEST_KAFKA_BROKERS`): 174 passed, 3 skipped (model-artifact tests). `./gradlew test` on JDK 17 with Docker: 27 tests, 0 failures, 0 skipped, including the 17 Testcontainers `PaymentIntegrationTest` cases. Extreme timestamps that clamp to the same bound still tie.

Dead-letter path against a real broker (same day, local container only): with the Compose `kafka` service (Apache Kafka 3.9.1, single node, topic auto-creation disabled), `PAYGUARD_TEST_KAFKA_BROKERS=127.0.0.1:19094 pytest -q tests/test_dead_letter_broker.py` passed 2 of 2 on each of two runs. One test stores a valid event, dead-letters `{not json` with `dlq.original.offset=1` and `dlq.error.class=JSONDecodeError`, and commits offset 2. The other, with the dead-letter topic absent, raises `DeadLetterError`, leaves no committed offset, and a restarted consumer in the group receives offset 0 again. This is not a load, multi-broker or packaged-consumer check.

## Case timestamp boundary guard, 17 December 2026 — local SQLite probe

Two valid ISO timestamps at the edges of Python's year range can overflow when converted to UTC. `_sortable` now catches that overflow and keeps the original timestamp, so `CaseStore.observe` can still record the event and `get_card_history` can retrieve it. A direct Python 3.13 SQLite probe exercised both `0001-01-01T00:00:00+14:00` and `9999-12-31T23:59:59-12:00`; `py_compile` passed. The new parametrized pytest regression is included in this PR; its check status is reported on the PR. This was not a broker or PostgreSQL check. Those exceptional values remain raw text and may not sort in true chronological order; ordinary representable timestamps still use fixed-width UTC.

## Request errors and event ordering, 17 December 2026 — local checks only

`pytest tests` with a throwaway PostgreSQL 14: 169 passed before, 170 after; Ruff passed. Kotlin `HttpErrorMappingTest`, `DomainPropertiesTest`, `IdempotencyHashTest` and `SettlementFixtureTest`: 8 passed. The Testcontainers `PaymentIntegrationTest` needs Docker and was not run. Against the built API on the same throwaway database, malformed JSON, missing fields, a bad date and a non-JSON content type returned 500 before and 400, 400, 400 and 415 after.

## Dead-letter handling for malformed events, 17 December 2026 — unit tests only, not broker-verified

**Superseded in part, 23–24 December 2026:** the broker points listed as unverified below were checked on a real broker, first by the 23 December opt-in tests and then by the 24 December packaged-consumer check, which [passed](#dead-letter-path-on-a-real-kafka-broker-24-december-2026--first-scored-run-passed). This section is kept as written on 17 December.

The owner decided the open question from the 11 December finding below: a malformed event goes to a durable dead-letter topic, and a failed dead-letter write halts processing. Both consumers now do this (`fraud/src/payguard_fraud/dead_letter.py`, commit `288f111`).

- **What ran.** macOS, Python 3.12, `pytest tests`: **166 passed, 3 skipped** (the skips need a PostgreSQL DSN), against 122 passed, 3 skipped before the change. The 44 new cases are in `fraud/tests/test_dead_letter.py`, written before the code. Ruff was clean.
- **Covered with fake Kafka clients.** The record is acknowledged before the commit, with raw bytes, key and position. A delivery error, flush timeout or `produce` exception halts with no commit. A retried database conflict writes the dead-letter record once. Store errors are not dead-lettered. Valid events never create a producer. The payload and key do not appear in output.
- **One check with the real client library.** Pointed at a closed port, the writer halted after about 10 seconds with `_MSG_TIMED_OUT`. This exercises the failure path only; no broker was involved.
- **Not verified.** No Kafka broker ran, and nothing used Docker. An acknowledged write, `acks=all`, the headers as a broker stores them, topic creation by `kafka-init` and `make topics`, offsets after a halt and restart, and the Prometheus scrape are all unverified. No scored check was rerun or reclassified.
- **Limits.** The broker has replication factor 1, so `acks=all` means one replica. Only parse and validation failures are dead-lettered. A valid-looking event that the store rejects still stops the consumer on the same offset: by the feature code, a timestamp without a time zone raises `TypeError` against a card history that has one.

## Sustained-load functional check of the PostgreSQL case store, 11 December 2026 — FIRST SCORED RUN FAILED

The [protocol](docs/CASE_STORE_LOAD_PROTOCOL.md) was committed **alone** at `8ffc47a` (SHA-256
`dcb9bba618b1e380601943e9b8ad96bac819f671b2f2d89bc0ddfa60cb43a186`) before the runner existed, and the
runner with its unit tests at `b790404` before any scored run. The scored run ran from `b790404` and is
saved at [`bench/case_store_load/first_2026-12-11.json`](bench/case_store_load/first_2026-12-11.json).
It **failed**, with exit code 1 and `verdict: fail`. This is the first scored run and its result stands;
it has not been retuned or rerun.

**Why this check existed.** Cases moved to PostgreSQL in the packaged stack on 23 October, and no load
test had ever exercised the PostgreSQL case store. Every earlier load result on this page used the older
SQLite case path and keeps its original scope and date.

**This is not a capacity, throughput or latency claim.** The host was shared and busy: thirteen
unrelated containers ran throughout and another agent worked on the same machine, and the load generator
ran on the machine under test, which this project's own analysis says invalidates rate conclusions. The
offered rate was a declared 100/s against a knee previously sampled near 730/s, chosen so the run would
not be rate-limited by the host. Timings in the evidence are descriptive only. The second-machine ladder
and the audit-retention decision remain open and are unaffected by this run.

**What failed.** Three of ten criteria:

| Criterion | Result | Measured |
|---|---|---|
| C3 case-store events: nothing lost, nothing orphaned | **FAIL** | **17,715** event rows against **18,000** authorizations: **285 missing**, 0 orphaned |
| C4 cases open exactly for scores at or above the threshold | **FAIL** | **16,450** cases against **16,735** expected: the **same 285** missing, 0 unexpected, 0 duplicates, 0 without an event |
| C8 case store did not deadlock or leak connections | **FAIL** | `case_deadlocks_delta` **1**; `cases_worker` health **false** after the run; one case backend left open |

**What passed.** C1: all **18,100** scored requests answered 200 with 0 HTTP errors and 0 transport
failures. C2: **18,000** outbox rows, one per authorization, all published, 0 duplicates, 0 unpublished.
C5: exactly one `case_opened` audit row per case, 0 duplicates. C6: idempotency held — 18,000 distinct
keys, 200 identical replays, all 50 changed bodies rejected, and 100 twin races produced no extra
attempts. C7: the ledger balanced with 0 unbalanced journals. C9: **259** analyst cycles, 269 reviewed
cases each with exactly one review, and all 10 review races had exactly one winner. C10: the run stayed
inside its declared budgets — 136,172 rows against a 200,000 budget, 18,650 requests against 20,000, the
CPU lock held throughout, and free disk never below **9.427 GiB** against the declared 8.5 GiB floor.

**What the failure means, stated no more strongly than the evidence supports.** The loss is specifically
in the **case-store event write path** under sustained concurrency: the authorization itself and its
outbox row were correct in every case (C1, C2), and no case exists without an event (C4's
`without_event` is 0), so the 285 missing cases are a *consequence* of the 285 missing events rather than
a separate defect. One deadlock was recorded and `cases_worker` was unhealthy when the run ended, which
is a plausible but **unproven** mechanism: nothing here establishes that the deadlock caused the loss, or
whether the worker stopped consuming before, during or after it. A separately frozen diagnostic is the
next step, and the failed result above stays as it is regardless of what that finds.

### Injected deadlock under sustained load, 11 December 2026 — FAILED on C10, but the fix held

Run under the frozen [load-injection protocol](docs/CASE_STORE_LOAD_INJECTION_PROTOCOL.md) (`59ac538`,
SHA-256 `e219ef88...544be9`), from source `8296d68`. Evidence
[`bench/case_store_load_injection/first_2026-12-11.json`](bench/case_store_load_injection/first_2026-12-11.json).
**Verdict: fail.** Two things must be said and neither should bury the other.

**The question this check existed to answer was answered, affirmatively.** A real deadlock was driven into
the consumer *during the scored window, under the same sustained load that lost 285 events on 11
December*, and the consumer absorbed it:

- **L1** — the consumer was genuinely the victim: its own captured log records **SQLSTATE 40P01**,
  `DeadlockDetected`, with PostgreSQL's own cycle (`Process 95652 waits for ShareLock on transaction
  60449; blocked by process 95454` … `while inserting index tuple in relation "cases"`). One injection
  attempt, consumer-victim on the first try, zero injector-victim attempts.
- **L2** — the retry fired and attempt 2 succeeded.
- **L3** — the consumer survived: **pid 45796 before and after**.
- **C3** — **18,000 case-store event rows against 18,000 authorizations, 0 missing, 0 orphaned**, where
  the original run lost 285. C4 likewise clean at 9,794 of 9,794 cases.

**Why it still failed: C10**, and the cause is narrower than it first looks. The check reported
**266,943 rows against its declared 200,000 budget**. That figure is **not what this run wrote**:
`rows_written` is computed as `sum(ledger_totals) + sum(case_totals)`, which counts **whole tables**, so
it accumulates across every check that has used the database. The disposable `p09load` stack has now been
**reused rather than rebuilt across four scored checks**, and the original protocol's set-up — which this
one incorporates by reference — says its containers and volumes "were created for this check and are
removed with it afterwards".

So the real deviation is the **reused stack**, and the budget breach is its arithmetic consequence. The
failure is still real: a declared condition was not met, and the first scored verdict stands as a fail.
But it is a failure of set-up hygiene and of a cumulative metric, not of the system under test writing
too much. Disk was never at risk either, with a 10.788 GiB minimum against an 8.5 GiB floor, and the
request budget held at 18,650 of 20,000.

**Crucially, this does not touch the scientific content of the run.** C3 counts
`events WHERE auth_id LIKE <this run's nonce>`, so its 18,000 of 18,000 is scoped to this run alone and
is unaffected by anything earlier checks left behind — which is why it reads exactly 18,000 after four
runs rather than some accumulated total. L1–L3 are likewise observations of this run's own consumer. The
demonstration stands; the housekeeping does not.

**One of the two fixes this pointed to is now made.** `rows_written` is measured as a **delta** —
whole-table totals captured before the run subtracted from those after — rather than as whole-table
counts. That is what the protocol's budget always described, since it enumerates rows the run *creates*
("~3,000 cards, ~3,000 controls … ~18,400 outbox"), so counting whole tables was a defect rather than a
design choice: it charged a run for every row earlier checks had left behind. A delta also works for
tables that carry no `auth_id` to scope by, which run-scoping in the C3 style could not. **This does not
revise the fail above**, which stands as the first scored verdict under its protocol, and it changes no
criterion — it makes the runner measure what the frozen protocol already specified.

The second fix is still open: either rebuild the disposable stack per check, as the incorporated set-up
says, or amend a future protocol to state plainly that the stack is shared across checks. That is a
set-up decision, not a code one. **C8 failed as well
and is excluded from the decision**, exactly as the protocol declared in advance, because this check
deliberately causes a deadlock.

So: **the repair is demonstrated under load; the harness that demonstrated it broke its own budget.**

### A poison message takes down a consumer permanently — three findings in one chain

Diagnosing this run surfaced something larger than the run itself.

**1. At the time, our own injection checker published a payload that other consumers could not parse.** The message
`case_deadlock_check.py` put on the shared `payguard.authorization` topic carried `authId`, `cardId`,
`merchantId`, `amountMinor`, `deviceId` and `merchantRisk` — but **no `mcc`**, which `ScoreRequest`
requires. It satisfied `CaseStore.observe` and nothing else.

**2. `feature_stream` was found already dead because of it**, crashed on that message from the *earlier*
isolated injection check, and it cannot recover: offsets are committed only after a whole batch, so the
poison message's offset is never committed and a restart re-reads and re-crashes on it. It has the
**exact unguarded shape `case_stream` had before the deadlock fix** — `try: while True: … finally:
consumer.close()`, with no handling around the body. It was left dead rather than restarted, since
restarting would immediately re-crash on the same offset.

**3. `case_stream` has the same vulnerability, and our fix does not cover it.** Verified directly:
`json.loads` on a malformed message raises `JSONDecodeError`, and `is_retryable()` returns **False** for
it, so `store_batch` re-raises, the exception leaves `main()`, and the consumer dies. The retry fix only
ever addressed *retryable* conflicts; a poison message is not one.

**And our supervision change makes this louder rather than safer.** `restart: unless-stopped` turns a
silent permanent death into an **infinite crash loop on the same uncommitted offset**. That is more
visible, which is worth something, but it is not recovery, and it is a direct consequence of the earlier
fix that should be stated plainly rather than discovered later.

**None of this was fixed in the scored run.** Deciding what a consumer should do with a message it can never process —
skip and commit, route to a dead-letter topic, or halt loudly — is a real design decision with data-loss
consequences either way, and it is recorded as a finding rather than taken unilaterally. The checker's
missing `mcc` was unambiguously our own defect. **Later correction:** commit `4575888` added `mcc` to the injected payload and a regression test that validates it with `ScoreRequest`. That prevents this checker from creating the same malformed message again; it does not repair the old uncommitted offset or either consumer's behavior on other malformed records. No scored check was rerun or reclassified by this correction.

**Later, 17 December:** the owner chose a dead-letter topic with a halt if it cannot be written; see [the section at the top](#dead-letter-handling-for-malformed-events-17-december-2026--unit-tests-only-not-broker-verified). The account above describes the code as it was on 11 December.

### Post-fix re-verification, 11 December 2026 — FAILED on C8, and NOT evidence the fix works

Run under the separately frozen [re-verification protocol](docs/CASE_STORE_LOAD_REVERIFY_PROTOCOL.md)
(`4d88de9`, SHA-256 `3d4ff07b...4bd723`), from source `7f902fb`, which contains both the retry fix and
the supervision change. Evidence
[`bench/case_store_load/postfix_2026-12-11.json`](bench/case_store_load/postfix_2026-12-11.json).
**Verdict: fail.** The 11 December failed run keeps its own result; this does not revise it.

**What improved.** The event loss did **not** recur. C3 passed with **18,000 case-store event rows
against 18,000 authorizations — 0 missing, 0 orphaned** (it was 17,715 and 285 missing). C4 passed with
16,629 cases against 16,629 expected, 0 missing, 0 unexpected, 0 duplicates. C1, C2, C5, C6, C7, C9 and
C10 all passed, and every service was healthy at the end.

**Why it still failed.** C8 requires that the case store neither deadlock nor leak connections.
`case_deadlocks_delta` was **1** and one case backend remained open, so C8 does not hold and the run is
reported as failed.

**The part that matters more than the verdict: this run does not show the fix working.** The case
consumer's own log is **empty — zero bytes**. The retry logging committed at `7f902fb` before the run
never printed, so **no retryable conflict ever reached the consumer**. The deadlock that C8 counted was
recorded database-wide by `pg_stat_database`, and with the consumer silent the likeliest source is the
concurrent analyst phase writing drafts, reviews and audit rows to the same case store — not the path
that was repaired.

So the clean C3 cannot be attributed to the retry fix. It is equally consistent with no deadlock having
hit the consumer this time, which is exactly what the protocol's **inconclusive** rule was written to
stop us concluding from. The honest reading is: the defect did not recur under this workload, and the
repaired path **remains unexercised under load**.

**Next step, already named in the protocol:** a check that **injects** a retryable conflict into the
consumer rather than waiting for one. Only that can show the retry absorbs a deadlock without loss. A
second useful follow-up is to attribute the deadlock properly — `pg_stat_database.deadlocks` is
database-wide and cannot say which client lost the race.

**A gap in the evidence itself:** the runner recorded `ran_from_commit` as `unknown`. The run was started
from `7f902fb` with a clean tree, confirmed at the time, but the evidence file does not capture it and
the runner should be taught to.

**Scope, unchanged.** No capacity, throughput or latency claim: the host was shared and the load
generator ran on the machine under test. Synthetic data only; no sign-in path ran, so no identity claim;
the seven-year retention figure is still a placeholder.

### Supervision added, 11 December 2026: the gap the fix deliberately left open

The deadlock fix above stops a *retryable* conflict from killing the consumer, but it explicitly did not
add supervision: a non-retryable fault, or a conflict outliving the attempt budget, still ended the
process permanently. Inspection showed why that mattered so much — **the Compose file declared no restart
policy on any of its services at all**, so every long-running service died for good on any unhandled
fault. That is exactly what the failed load run saw: `cases_worker` unhealthy at the end, with nothing to
bring it back, and 285 authorization events left unconsumed behind it.

`restart: unless-stopped` is now set on the **14 long-running services**: `api`, `cases-api`,
`cases-worker`, `dex`, `features`, `gateway`, `grafana`, `kafka`, `oauth2-proxy`, `outbox`, `postgres`,
`prometheus`, `redis` and `score`. Four services are deliberately left without it: `kafka-init` and
`cases-db-init` are one-shot jobs that other services wait on through
`condition: service_completed_successfully`, and restarting them would break that dependency; `simulator`
is a demo run under its own profile that is meant to exit; and `console` serves static files with no
long-running command. `docker compose --profile stream --profile packaged config` renders cleanly and the
rendered output was checked service by service.

**What this does and does not buy.** Combined with the SQLSTATE-based retry, the consumer now survives a
deadlock without restarting, and survives anything else by being restarted. It does **not** make delivery
exactly-once, add alerting, or bound how long a crash-loop may continue; a service that fails on every
start will restart forever without anyone being told. **This has not been re-scored**: the failed load run
of 11 December stands as the first scored result, and any rerun needs its own separately frozen protocol.
No claim is made that the 285-event shortfall would not recur, only that the process would now come back.

### Diagnosis, 11 December 2026: a retryable deadlock killed the consumer

The cause was established by reading the code, not by another load run.

`case_stream.main` stored each message with **no exception handling at all** — only
`finally: consumer.close()` — while `CaseStore._tx` re-raises on `except BaseException` after rolling
back. A PostgreSQL deadlock (SQLSTATE **40P01**) is a normal, expected conflict under concurrency and is
resolved by retrying the transaction. Instead it propagated out of `main` and **ended the process**, and
nothing supervises or restarts that worker: a search for a restart policy, supervisor or process manager
for it finds none. Every authorization event after that point went unconsumed.

That single root cause explains all three failed criteria: C8's recorded deadlock and unhealthy worker
are the death itself, C3's 285 unwritten events are everything that arrived afterwards, and C4's 285
missing cases follow from C3 — which is why C4 reported 0 unexpected cases, 0 duplicates and 0 cases
lacking an event. A partial-write or corruption fault would not look like that.

**Correction to the wording above, which matters for how serious this is.** The 285 events were **not
lost from Kafka**. Their offsets were never committed, because the fix's own invariant held: a batch is
committed only after every message in it is stored. They remained pending in the topic and would have
been replayed by a restarted consumer. So this was an availability and completeness failure of the case
store, not destruction of data. The run's measurement of "285 missing" describes the case-store state
correctly; the mechanism is an unsupervised crash, not data loss. The module's `at-least-once` docstring
was therefore only true given a restart that nothing provided.

**The fix** (`fraud/src/payguard_fraud/case_stream.py`): `store_batch` retries a whole batch on a
retryable conflict with bounded, increasing backoff, and commits only after the entire batch is stored.
Retryability is decided by **SQLSTATE** (40001 serialization failure, 40P01 deadlock detected) rather
than message text, with SQLite's `database is locked` matched by message since it carries no SQLSTATE. A
non-retryable error — an undefined column, say — is raised immediately and never retried, so real bugs
still fail loudly. Replaying a batch re-stores messages that already succeeded, which is safe **only**
because `CaseStore.observe` is idempotent per authorization id; that dependency is now stated in the
code rather than left implicit. The attempt budget and backoff are environment-tunable
(`PAYGUARD_CASE_STREAM_ATTEMPTS`, `PAYGUARD_CASE_STREAM_BACKOFF`).

Six regression tests in `fraud/tests/test_case_stream_deadlock_retry.py` pin this: a deadlock and a
serialization failure are retryable while an undefined column is not; one mid-batch deadlock is retried
and every event is still stored; a persistent deadlock exhausts a bounded backoff and never commits; a
non-retryable error is raised with no retry; the whole batch is still stored before the single commit;
and an idle consumer commits nothing. The repo suite goes from 74 to **80 passed, 3 skipped**, and the
four pre-existing commit-semantics tests still pass for both consumers.

**What this fix does not do.** It does not add supervision. A non-retryable fault, or a conflict that
outlives the attempt budget, still stops the worker and still needs a restart policy — that remains
open, and it is the deeper lesson of this run. It has also **not been re-scored**: the failed run above
stands as the first scored result, and any rerun needs its own separately frozen protocol. The
`feature_stream` consumer shares the original unguarded pattern; it was healthy in this run and was
deliberately left unchanged rather than altered without evidence.

**Scope.** Synthetic cards, companies and authorizations only; no real fraud labels and no real network.
PostgreSQL, Redis and Kafka were the real Compose services while the API, outbox publisher, scorer and
both consumers ran as host processes. No sign-in path ran: Dex, oauth2-proxy, the nginx gateway and the
console were down and the case API ran in local single-identity mode, so this makes no identity claim and
the 23 October identity results keep their own scope. The seven-year audit retention figure remains a
placeholder, not an agreed policy.

### Injected-deadlock check of the case consumer, 11 December 2026 — PASS, I1 through I5 all hold

The post-fix re-verification above lost no events but proved nothing: the consumer's own log was empty,
so no retryable conflict ever reached it, and the one deadlock `pg_stat_database` counted that run is
database-wide and most plausibly came from the concurrent analyst phase rather than the repaired path.
This check stops waiting for a deadlock and **causes** one, in the consumer specifically. The protocol
([`docs/CASE_STORE_DEADLOCK_INJECTION_PROTOCOL.md`](docs/CASE_STORE_DEADLOCK_INJECTION_PROTOCOL.md), SHA-256
`ddb6d92da85073a3120b20c49999db0b80e20254ef888645d7027588ff525ba4`) was committed alone at `8c646ce`
before the checker existed. The checker and its unit tests
([`fraud/src/payguard_fraud/case_deadlock_check.py`](fraud/src/payguard_fraud/case_deadlock_check.py),
[`fraud/tests/test_case_deadlock_check.py`](fraud/tests/test_case_deadlock_check.py)) were committed at
`961d577` before any scored run. The scored run ran from `961d577` with a clean tree apart from the
pre-existing untracked `.DS_Store`, which the runner now records directly via `git rev-parse HEAD`
instead of defaulting to `unknown` as the post-fix re-verification's evidence did. Evidence:
[`bench/case_store_deadlock/first_2026-12-11.json`](bench/case_store_deadlock/first_2026-12-11.json).
**Verdict: pass**, on the first and only scored attempt — not repeated to look for a different result.

**The injection.** A separate injector session opened its own transaction and inserted a placeholder
`cases` row for a fresh synthetic authorization's `case_id` *before* that authorization's Kafka message
existed, taking the lock the consumer's own `CaseStore.observe` transaction would need second. The
message was then produced directly onto `payguard.authorization`; once `pg_stat_activity` confirmed the
running case consumer (pid 45796, the same host process the earlier load runs used) was genuinely
blocked waiting on a lock, the injector requested the consumer's own held row too, completing the cycle.
PostgreSQL's deadlock detector chose a victim within about a second, on the **first** attempt, with no
need to retry the induction.

| Criterion | Result | Evidence |
|---|---|---|
| I1 — consumer genuinely the victim | **PASS** | Captured stderr: `case_stream: retrying batch after attempt 1/5 hit a retryable conflict (DeadlockDetected: deadlock detected ... CONTEXT: while inserting index tuple (129,43) in relation "cases")`. `DeadlockDetected` is psycopg's own fixed mapping for SQLSTATE **40P01**, confirmed directly against the driver's error table rather than inferred from text. |
| I2 — retry fired and a later attempt succeeded | **PASS** | Same captured stderr, next line: `case_stream: batch succeeded on attempt 2/5 after a retryable conflict (messages=1)` — attempt 2 after attempt 1. |
| I3 — nothing lost | **PASS** | The one authorization sent has exactly one `events` row and one `cases` row, independently queried, with the genuine payload (not the injector's rolled-back placeholder): 0 missing, 0 orphaned, 0 duplicated. |
| I4 — consumer survived | **PASS** | Same pid (45796) before and after, alive at both points, confirmed independently with `ps`; it was neither killed nor restarted. |
| I5 — cleanup | **PASS** | The injector was not the victim this time, so its own placeholder insert succeeded and was then rolled back deliberately rather than committed, so the consumer's retry wrote the genuine row, not a placeholder; `pg_stat_activity` showed exactly one backend on `payguard_cases` afterward, no stray injector session; free disk 12.075 → 12.072 GiB, nowhere near the 8.5 GiB floor. |

**Victim selection is PostgreSQL's.** Zero of the (one) induction attempts had the injector as the
victim; the first attempt made the consumer the victim directly. This is not evidence of anything about
how often either side wins — with one attempt, no distribution claim is possible — only that this run
did not need to retry the induction to exercise the fault.

**What this closes, and what it does not.** The repaired retry path in `case_stream.store_batch` is now
genuinely exercised: a real PostgreSQL deadlock reached the consumer, it retried, and it kept the event
without dying or being restarted. This directly answers the question the post-fix re-verification left
open. It does **not** re-run the sustained-load protocol that lost 285 events on 11 December — that
failure stands and has not been rescored — and it says nothing about many concurrent conflicts, a
conflict that outlives the five-attempt budget, a non-retryable fault, or bounding a crash loop, none of
which this check touches. One laptop, one disposable database, synthetic authorizations.

**Scope.** Not a load or capacity check: the workload was one deliberately induced deadlock, nothing
more. PostgreSQL, Redis and Kafka were the disposable `p09load` Compose project, already running and
reused rather than rebuilt; the case consumer was the same long-running host process the load checks
used. No sign-in path ran and no identity claim is made. The seven-year audit retention figure remains a
placeholder, not an agreed policy.

## Packaged sign-in and PostgreSQL case store, 23 October 2026

The packaged stack now puts an nginx gateway, oauth2-proxy and a local Dex identity provider in front of the console and case API. The case API runs in proxy mode, and `cases-api` and `cases-worker` share their own PostgreSQL database. Everything ran in a disposable Compose project (`p09idcheck`) on an Apple M3 Pro (11 cores) with Docker Desktop 29.5.3, and was removed with its volumes afterwards. All data was synthetic. Record: [`bench/packaged_identity_2026-10-23.json`](bench/packaged_identity_2026-10-23.json), with image versions and IDs.

The check lists were committed before the first stack run. **The first attempt did not pass**: the identity check got 21/22, the browser run stopped at its first page, and the header check got 1/7. There were three causes:
- nginx rewrote the relative sign-in redirect to the container's own port 80;
- oauth2-proxy's default `approval_prompt=force` made Dex show a consent screen at every sign-in;
- the header check sent requests before its stand-in was listening.

After fixing all three (`absolute_redirect off`, `--approval-prompt=auto`, and a stricter readiness wait), the stack was rebuilt from empty volumes and every check was rerun. The counts below come from that rerun.

| Check | Passed | Evidence |
|---|---:|---|
| Gateway headers, against stand-in upstreams | 7/7 | [`gateway_header_check.json`](bench/gateway_header_check.json) |
| Sign-in, roles and PostgreSQL store through the gateway | 22/22 | [`identity_stack_check.json`](bench/identity_stack_check.json) |
| Headless Chrome through the real gateway and Dex login | 11/11 | [`case_review_stack_browser.json`](bench/case_review_stack_browser.json) |
| `make case-review-browser` (dev path: Vite proxy, browser-set headers, SQLite) | 10/10 | [`case_review_browser.json`](bench/case_review_browser.json) |

- **Signed out.**
  - A case API call or payments API call through the gateway gets 401.
  - A page load is redirected to `/oauth2/start`, and from there to Dex's login form.
  - A wrong password gets 401 from Dex, and a non-JWT bearer token gets 401.
  - Forged `X-PayGuard-User`, `-Role` and `-Proxy-Token` headers without a session get 401, even with the default proxy token. Nothing listens on 127.0.0.1:18087.
- **Forged headers while signed in.** The analyst sent `X-PayGuard-Role: lead`, `X-PayGuard-User: mallory` and a proxy token. `/me` still reported `analyst@payguard.local` (analyst), and a review attempt got 403. In the browser, the console showed the analyst identity with the review buttons disabled.
- **What the gateway forwards.** Run against a stand-in that echoes headers, the case API received only `Host`, `Accept`, `X-Forwarded-For`, the three identity headers set by the gateway, and nginx's `Connection` header. `X-PayGuard-Extra`, `X-Payguard-Role-Override`, `Authorization`, `Cookie` and `X-Forwarded-User` were dropped, and POST bodies and `Content-Type` arrived intact. An email missing from the role table arrived with no role header. The payments API received no `X-PayGuard-*` header.
- **Roles.**
  - An analyst could list, read and draft a case, but got 403 on review and on `/audit`.
  - A lead's decision was recorded under `lead@payguard.local`, and a second decision on the same case got 400.
  - In the browser, the history read "APPROVED by lead@payguard.local (lead)", and the audit trail named the analyst for `draft_saved` and the lead for `review_recorded`.
  - Signing out at `/oauth2/sign_out` ended the session: the next API call got 401.
- **PostgreSQL.**
  - The decision, the review-history row and the audit rows (`case_opened` by `system:case-stream`, `draft_saved`, `review_recorded`) were read back from `payguard_cases`.
  - After `docker compose restart cases-api`, the API answered again within 0.5 s. The same decision and history came back, and the earlier audit rows were unchanged.
  - The `payguard_cases` role was refused a connection to the ledger database. Running the database init a second time exited 0.
- **Concurrent decisions.** For each of five cases, two lead requests (APPROVED and REJECTED) were released together through the gateway. Every pair gave one 200 and one 400, and each case stored exactly one review. This used one `cases-api` process, with FastAPI's thread pool and two database connections. The cross-process race is the opt-in test below.
- **Schema setup.** Four openers ran the table creation at once on an empty database, 10 times. Without a lock, all 10 repeats raised `UniqueViolation` in three of the four openers. With `CaseStore`'s advisory lock, none of the 10 did. The three opt-in PostgreSQL tests, including a new concurrent-first-open test, passed against a `payguard_cases_it` database on the stack's PostgreSQL 16.15.
- **Authorization smoke.** The simulator made eight enforce-mode authorizations. The first was approved by rules fallback, as expected after a cold start, and the other seven were model declines at score 1.0, with 13.9–74.8 ms per API call. The case worker opened seven cases in PostgreSQL from Kafka. The simulator then signed in as the demo analyst with Dex's password grant and drafted the last case through the gateway (rules-fallback draft, eight citations, `drafted_by` set to the analyst). Its report was written inside the container, so `bench/burst_results.json` is still the 11 October run.
- **Tests.** `./gradlew cleanTest test` passed **24 tests** (Kotlin unchanged). `pytest` passed **33 with 3 skipped**: two new simulator sign-in tests, and the new PostgreSQL test, which skips without `PAYGUARD_TEST_PG_DSN`. With the DSN set, all three PostgreSQL tests passed. Ruff passed, and Vitest passed 3.
- **The dev-path browser review** was rerun with Chrome 156.0.8078.47, so `bench/case_review_browser.json` now records this run rather than the 20 October one.
- **Limits.**
  - The demo users, client secret, cookie secret and proxy token are public local-demo-only values.
  - Everything is plain HTTP on loopback, and the cookie is not marked secure.
  - Roles come from a table in the gateway config, not from Dex groups.
  - The Kotlin API's own port 8086 is still open without authentication, for scripts.
  - Cases in the old `casesdata` SQLite volume are not migrated.
  - No load test has been run with the PostgreSQL case store. The 22 October CPU and saturation figures used SQLite for cases, and PostgreSQL now does that work as well.
  - Audit retention is still the seven-year placeholder.

## Profiling the API, 23 October 2026

The Kotlin API was the next-largest CPU user after the scorer (about 1.75 ms per authorization at 600/s on 22 October). Java Flight Recorder ran inside the API container during a 30-second run at 600/s, sampling every millisecond with 512-frame stacks. Only the 1,210 samples inside the measured window were counted. Record: [`bench/api_profile_ab_2026-10-23.json`](bench/api_profile_ab_2026-10-23.json); the raw recordings were not kept.

- **There is no hotspot.** No single frame took more than 3% of samples. The time is spread over Ktor's request pipeline and coroutines, JSON encoding and decoding, the PostgreSQL driver and the JDK HTTP client calling the scorer.
- **Removable items:**
  - Formatting the idempotency hash as hex one byte at a time with `String.format` took 3.1%.
  - Regex matching took about 4%. Compiling each validation regex on every request was a further 0.8% in a coarser recording.
  - Separately, `Database.transaction` set READ COMMITTED on every transaction although the pool already sets it, which costs PostgreSQL one extra statement per transaction.

All three were changed:
- the hash uses `HexFormat`, with identical output, checked against the FIPS 180-2 test vector;
- the regexes are compiled once;
- the redundant `SET` is gone.

An A/B at 600/s compared old and new API images only, in alternating order on fresh databases:

| CPU per authorization | Before (2 runs) | After (3 runs) |
|---|---:|---:|
| Whole stack | 5.05, 5.19 ms | 4.70–5.47 ms |
| API | 1.38, 1.47 ms | 1.26–1.52 ms |
| PostgreSQL | 0.66, 0.69 ms | 0.58–0.72 ms |

- **No measurable difference.** The ranges overlap. The changes are kept because they are correct and remove one SQL statement per transaction, but they are not a CPU saving that can be claimed.
- **One "before" run was disturbed and is excluded.** It dropped 3,188 iterations, returned 133 errors and had a p99 of 5 s, with every container's CPU per authorization about three times the others. The cause was not identified; the run is kept in the evidence.
- **Don't compare across days.** The same code used about 5.1 ms per authorization here against 6.3 ms on 22 October, so compare runs only within one A/B.
- **Where savings would come from:** not from merging spend queries. In this workload the cards carry only a velocity control, so the day and month spend queries never run. An approved authorization makes ten SQL statements (nine for a decline) plus the commit: idempotency read, card lock, controls read, velocity count, holds sum, posting balance, authorization insert, attempt insert, outbox insert and idempotency write. Joining the card and controls reads, or the holds and balance reads, would save at most two round trips, which is probably below what this A/B can resolve. The more useful next measurement is the ladder from a second machine.

Limits: one excluded run, one machine with k6 on it, and a synthetic workload.

## Saturation re-measured after the CPU savings, 22 October 2026 (evening)

This is the same ladder as the late-afternoon saturation section, run with both CPU changes in (reason codes only for declines, and batched Kafka traffic). Each run used a fresh database and the default 4 scorer workers × 1 thread. There were two passes, the second in reverse order. CPU was measured as in the sections below. Record: [`bench/full_path_knee_2026-10-22_evening.json`](bench/full_path_knee_2026-10-22_evening.json).

| Offered | Pass 1: completed / dropped, p50 / p99 | Pass 2: completed / dropped, p50 / p99 | Before the changes (single run) |
|---:|---:|---:|---:|
| 750/s | 11,126 / 125, 9 / 604 ms | 10,940 / 311, 11 / 899 ms | 10,932 / 318 |
| 850/s | 12,113 / 638, 28 / 1,216 ms | 12,608 / 142, 8 / 573 ms | 9,273 / 3,477 |
| 950/s | 12,172 / 2,079, 1,026 / 1,661 ms | 13,893 / 357, 28 / 753 ms | — |
| 1,050/s | 9,695 / 6,055, 1,587 / 2,264 ms | 13,911 / 1,839, 741 / 1,650 ms | — |

- **The ceiling moved up.** At 850/s the stack now completes 12,100–12,600 of 12,750 authorizations, against 9,273 before, and the best completed rate was about 925 a second, against about 730.
- **750/s is no cleaner than before.** Both passes dropped a few percent with a p99 near 0.6–0.9 s, so the point where everything completes comfortably is still around 700/s.
- **Near saturation the runs disagree.** The first pass collapsed at 950/s where the second held. On this laptop the ceiling is a range, roughly 850–925 completed a second, rather than one number. Ordinary desktop applications were open and used about one core.
- No run had errors; overload showed up as dropped iterations and rules fallback.

Limits: two passes per rate, k6 on the same machine, and a synthetic workload.

## Batched Kafka publishing and offset commits, 22 October 2026 (evening)

Kafka was the third-largest CPU user per authorization (about 1.4 ms). The outbox publisher waited for each record's acknowledgement and ran one UPDATE per row, and both Python consumers made a synchronous offset commit after every message. That is three broker round trips per authorization before any fetches. Now the publisher sends a whole polled batch (up to 100 rows), flushes once, checks every acknowledgement and marks the rows with one `UPDATE … WHERE id = ANY(?)`. The consumers take up to 500 messages per `consume()` call and commit once after the whole batch is applied. Record: [`bench/kafka_batching_2026-10-22.json`](bench/kafka_batching_2026-10-22.json).

Same method as the section below, at 600/s with `PAYGUARD_EXPLAIN=declines` in both builds. The old images were built from commit `954f2dc`, and builds alternated (old, batched, batched, old, old, batched). Medians of three runs, with ranges:

| CPU per authorization | Before | Batched |
|---|---:|---:|
| Kafka broker | 1.45 ms (1.38–1.49) | 0.53 ms (0.39–0.59) |
| Outbox publisher | 0.67 ms (0.61–0.69) | 0.35 ms (0.27–0.40) |
| Feature consumer | 0.53 ms (0.51–0.53) | 0.19 ms (0.17–0.21) |
| Case consumer | 0.42 ms (0.36–0.43) | 0.34 ms (0.32–0.34) |
| Whole stack | 8.21 ms (7.71–8.47) | 6.34 ms (5.34–7.17) |

- **Kafka's CPU fell by about 60%,** and every batched run was below every old run. The stack total fell by about 23%; the highest batched run is still below the lowest old one.
- **The case consumer barely changed,** because each event still costs a write to its SQLite store.
- **Other services did not move consistently.** The API, PostgreSQL and the scorer vary more between runs (the scorer 1.85–2.42 ms) than any effect here.
- **Delivery is still at least once.** Rows are marked published only after every record in the batch is acknowledged, and a failed send rolls the batch back for a later retry. Consumers commit only after the whole batch is applied, so a crash replays at most one batch, and both stores already ignore repeated authorization IDs. New tests cover each of these: two Testcontainers tests for the publisher and four for the consumers.
- All batched runs completed 9,000 or 9,001 of 9,001 authorizations with no errors.

Limits: one machine with k6 on it, three runs per build at a single rate (the knee was not re-measured), and a synthetic workload. A shared lock kept the other heavy jobs on the laptop paused during these runs, but light work may still have run.

## Reason codes only for declines, 22 October 2026 (evening)

In process, `Scorer.score` took 579 µs per call, and 514 µs of that was LightGBM's TreeSHAP for the reason codes (3,000 calls, one thread). The trees are deep (mean depth 13.5, maximum 22), and TreeSHAP's cost grows with the square of depth. `PAYGUARD_EXPLAIN=declines` skips it unless the score reaches the 0.1 decline threshold, which is also where a case opens. A test checks that scores, decisions and every declined result's codes are identical under both settings. Record: [`bench/explain_ab_2026-10-22.json`](bench/explain_ab_2026-10-22.json).

Each run used a fresh database, the default 4 scorer workers × 1 thread, a 100/s warm-up and a measured 15 seconds of `bench/load_full.js`, with the two settings alternated. CPU here is each container's cumulative cgroup time over the measured window, divided by completed authorizations. It leaves out k6 and Docker's VM, so it reads lower than the docker-stats estimate in the next section; compare it only within this table.

| Offered | Setting | Runs | Stack CPU per authorization | Scorer CPU per authorization | p99 | Dropped |
|---:|---|---:|---:|---:|---:|---:|
| 600/s | always | 3 | 8.34 ms (8.17–8.54) | 2.64 ms (2.52–2.66) | 461 ms (368–645) | 31 (14–118) |
| 600/s | declines | 3 | 7.69 ms (7.55–7.89) | 2.10 ms (2.09–2.15) | 348 ms (281–364) | 0 (0–15) |
| 750/s | always | 2 | 8.10, 8.63 ms | 2.67, 2.90 ms | 375, 625 ms | 0, 61 |
| 750/s | declines | 2 | 8.56, 8.87 ms | 2.62, 2.63 ms | 414, 569 ms | 12, 83 |

Medians with ranges at 600/s; both values at 750/s.

- **At 600/s it helps consistently.** All three `declines` runs used less scorer and stack CPU than all three `always` runs: about 0.5 ms less scorer CPU per authorization (20%) and 8% less across the stack.
- **The saving is limited by this workload.** 57% of its authorizations score at or above 0.1, so TreeSHAP still runs for most of them; only the model's approvals are spared.
- **At 750/s there was no measurable difference** in two pairs. Near saturation, run-to-run contention is larger than the saving.
- **The knee is approximate.** One `always` run at 750/s completed every scheduled authorization, which the single 750/s run in the next section did not.
- **What changes for callers.** Authorizations the model approves now return an empty `modelReasonCodes` list. Model declines and cases keep their codes. `PAYGUARD_EXPLAIN=always` restores codes on every score.

Limits: one machine with k6 on it, three runs per setting at 600/s and two at 750/s, and a synthetic workload and model.

## Where the scored path saturates, 22 October 2026 (late afternoon)

Same method as the repeated runs below: each run started from a fresh database (its own Compose project and new volumes), with a 100/s warm-up before the measured 15 seconds. The setting was the default 4 scorer workers × 1 thread, with the keep-alive fix. During each run, the API's PostgreSQL connections and the containers' CPU were sampled; the samplers add a little load of their own. These are single runs. Record: [`bench/full_path_limit_2026-10-22.json`](bench/full_path_limit_2026-10-22.json).

| Offered | Completed / dropped | p50 / p95 / p99 | Rules fallback | API pool: idle in transaction / idle | Container CPU (of 1,100%) |
|---:|---:|---:|---:|---:|---:|
| 600/s | 9,001 / 0 | 20.7 / 208 / 394 ms | 225 | 12.8 / 4.5 | 732% |
| 700/s | 10,501 / 0 | 35.6 / 235 / 409 ms | 263 | 14.4 / 2.6 | 740% |
| 750/s | 10,932 / 318 | 459 / 770 / 973 ms | 352 | 16.2 / 0.3 | 783% |
| 850/s | 9,273 / 3,477 | 1,259 / 1,656 / 1,878 ms | 702 | 16.3 / 0.8 | 800% |

- **The knee is about 730 authorizations a second.** 600 and 700/s completed every scheduled authorization with no errors, but the tail was heavy (p99 about 400 ms). At 750/s all 20 pooled connections were in use, latency jumped and k6 dropped iterations. At 850/s fewer authorizations completed than at 750.
- **More scorer workers barely help.** 6 or 8 workers at 850/s raised throughput by about 10%. Scorer CPU stayed near 285% either way.
- **The laptop runs out of CPU.** At 800/s macOS reported 1–2% idle: Docker's VM used 550–720% and k6 50–145%. All the services and the load generator share the same 11 cores, so the ceiling is total CPU rather than one component. The connections idle in transaction are waiting on a scorer that slows down as the machine fills.
- **Where the CPU goes.** At 750/s the stack used about 11 ms of CPU per authorization: scorer 3.7 ms, API 2.4, PostgreSQL 1.5, Kafka 1.4, outbox 0.7.
- **Inside the scorer.** In process, a full score costs 0.61 ms (2,000 calls, one thread). LightGBM's TreeSHAP for the three reason codes is 0.56 ms of that; the ONNX model run is 0.007 ms.
- **Contention, not serving code.** Loaded alone at 500/s, with only Redis running beside it, the scorer container used **1.2 ms** of CPU per request. Serving (HTTP, FastAPI and pydantic, the Redis lookup) therefore adds about 0.6 ms. The 3.7 ms per authorization in the saturated stack is mostly the cost of CPU contention.
- **httptools and uvloop.** Swapping uvicorn's pure-Python h11 server for the C parser and uvloop cut the scorer-alone cost by 18% in one A/B pair and 6% in the other (1.23 and 1.24 ms against 1.01 and 1.17 ms). That is too small and inconsistent to adopt yet.

Next steps: run the load generator on a separate machine, and lower CPU per authorization across the services. For example, compute TreeSHAP reason codes only where they are shown, which is about half of the scorer's own cost (done that evening; see the section above). Limits: one machine, sampling overhead, single runs, and a synthetic workload and model.

## Repeated load runs, the 500/s ceiling and its fix, 22 October 2026 (afternoon)

Every run here started from a fresh, empty database: its own Compose project with new volumes, removed afterwards. The project's usual volumes were not touched. Each run had a 15-second warm-up at 100/s, a 10-second pause, then the measured 15 seconds of `bench/load_full.js`. There were three repeats of every setting and rate, with the order of settings rotated between repeats. Other applications on the Mac were light this time. Record: [`bench/full_path_repeat_2026-10-22.json`](bench/full_path_repeat_2026-10-22.json); raw k6 summaries: [`bench/full_path_repeat_k6/`](bench/full_path_repeat_k6/).

**Before the fix** (images from commit `c11b991`). Medians of three runs, with the range of rules fallbacks:

| Setting | 250/s p50 / p95 / p99 | 250/s fallback | 500/s completed / dropped | 500/s p50 | 500/s fallback |
|---|---:|---:|---:|---:|---:|
| 1 worker, default threads, V3/V4 indexes dropped | 25.0 / 85.9 / 145.0 ms | 622 (222–996) | 5,426 / 2,075 | 1,346 ms | 4,840 |
| 1 worker, default threads | 23.8 / 82.0 / 138.4 ms | 379 (184–2,245) | 5,572 / 1,928 | 1,303 ms | 4,560 |
| 4 workers, 1 thread each | 4.7 / 49.6 / 153.5 ms | 4 (0–20) | 6,311 / 1,190 | 1,131 ms | 7 (4–71) |

The repeat confirmed that 4 workers × 1 thread almost removes rules fallback at 250/s. On a fresh database the indexes made no clear difference, as expected: a 15-second run does not grow the tables enough. Their benefit is the growing-table measurement in the follow-up section below.

**Why 500/s still saturated.** At 500/s, 4, 6 and 8 single-thread workers all completed about 430 authorizations a second, although the scorer rarely missed its 50 ms deadline. The diagnosis, step by step:
- Sampling `pg_stat_activity` during a 4 × 1 run showed all 20 of the API's pooled database connections in use, about 19 of them "idle in transaction". The API holds a connection, and the card row lock, while it waits for the scorer. With the model off, the same load left the pool nearly idle and ran at 1.4 ms p50.
- k6 sending the same requests straight to the scorer at 500/s got 2 ms p50 with 4 workers, so the scorer was not slow.
- A Java `HttpClient` probe with the API's settings took 44–49 ms per call to the scorer even with one thread on an idle stack. So did a Python client inside the scorer container, on `GET /health` as well as `POST /score`. A new connection per request took 1.4 ms; only keep-alive connections stalled. With one uvicorn worker a keep-alive call took 1.3 ms, with two it took 48 ms.
- The cause is in uvicorn 0.54. With `--workers` above 1, uvicorn creates the listening socket itself, with protocol number 0. asyncio turns on `TCP_NODELAY` only for sockets whose protocol is TCP, so every worker connection kept Nagle's algorithm on. uvicorn writes the response headers and body separately, and on a keep-alive connection the body waited for the client's delayed acknowledgement, about 40 ms on Linux. Twenty connections at about 46 ms each allow roughly 435 authorizations a second, which matches what was measured. k6 on the Mac never saw this because Docker Desktop's port forwarder acknowledges immediately.

**The fix.** [`nodelay.py`](fraud/src/payguard_fraud/nodelay.py) is a small subclass of uvicorn's h11 protocol that sets `TCP_NODELAY` on every connection, and Compose starts the scorer with `--http payguard_fraud.nodelay:NoDelayH11Protocol`. With 4 workers a keep-alive call now takes 1.3 ms. The Java probe went from 48.9 ms to 1.5 ms per call with one thread, and from 444 to 1,698 calls a second with 20 threads. Three new tests cover the socket option and uvicorn loading the class.

**After the fix.** Medians of three runs:

| Setting | 250/s p50 / p95 / p99 | 250/s fallback | 500/s completed / dropped | 500/s p50 / p95 / p99 | 500/s fallback |
|---|---:|---:|---:|---:|---:|
| 1 worker, default threads | 31.8 / 99.2 / 185.0 ms | 864 (815–1,851) | 5,319 / 2,181 | 1,393 / 1,847 / 2,111 ms | 4,736 |
| 4 workers, 1 thread each | **4.3 / 17.5 / 74.4 ms** | **11 (3–20)** | **7,501 / 0** | **6.9 / 75.1 / 173.7 ms** | **43 (22–132)** |

With the fix, 4 workers × 1 thread completed every scheduled authorization at 500/s in all three runs, with 0.3–1.8% rules fallback and no errors. One worker is unaffected by the fix (single-worker uvicorn already set `TCP_NODELAY`) and still saturates at 500/s, because one process is CPU-bound. **Compose now defaults to 4 workers with 1 thread each**, and a plain start was checked to run 4 worker processes with the new protocol.

**The next limit.** Single exploratory runs with 4 × 1 saturated at 750/s (10,233 completed, about 680 a second, with 1,017 dropped and 5% fallback) and at 1,000/s (11,314 completed, 3,686 dropped). Fallback stayed low, so the scorer deadline is not the main limit there. The candidates are the API's 20-connection pool held during the scorer call, scorer CPU and PostgreSQL commit cost. This has not been diagnosed.

**Correction.** The follow-up section below said 500/s still saturated with 4 × 1, "so the scorer is no longer the only limit". The limit was this keep-alive stall in the multi-worker scorer, made worse because the API holds a pooled connection while it waits. The first batch's 1-worker runs did not have the stall; there, the single process was CPU-bound.

Limits: a synthetic workload and model on one machine over Docker networking, not a production capacity claim. There are three repeats per cell, with no confidence intervals. The 750/s and 1,000/s figures are single runs. Tests: pytest 25 passed and 2 skipped (3 new), Ruff clean. The Kotlin code did not change, so Gradle was not rerun.

## Load-test follow-up: scorer settings and two database fixes, 22 October 2026

These runs came after the first batch below, while the database was growing and other applications were loading the Mac (load average up to 24.7). Treat the latencies as indicative. Record: [`bench/full_path_followup_2026-10-22.json`](bench/full_path_followup_2026-10-22.json).

- **Scorer settings.** The scorer can now run several worker processes (`PAYGUARD_SCORE_WORKERS`, default 1) and cap ONNX Runtime and LightGBM threads per request (`PAYGUARD_SCORER_THREADS`, default 0, meaning no cap). A test shows the cap changes no score, decision or reason code. Results:

  | Setting | 250/s p50 / p99 | 250/s fallback | 500/s p50 | 500/s fallback | 500/s dropped |
  |---|---:|---:|---:|---:|---:|
  | 1 worker, default threads (first batch) | 16.2 / 69.0 ms | 114 | 1,254 ms | 4,005 | 1,703 |
  | 4 workers, default threads | 51.4 / 216.5 ms | 50 | 1,424 ms | 167 | 2,283 |
  | 4 workers, 1 thread each | **3.8 / 59.3 ms** | **10** | 1,058 ms | 12 | 976 |

  With default threads, each request used one thread per core: the scorer container peaked at 807% CPU while the API stayed under 45%. Extra workers therefore oversubscribed the CPU and made latency worse. Capping each worker to one thread gave the best 250/s figures measured. 500/s still saturated, so the scorer is no longer the only limit. The defaults are unchanged; the best setting here was 4 workers with 1 thread each. *(Later the same day the repeated runs above traced that 500/s limit to a keep-alive stall in the multi-worker scorer, fixed it, and made 4 workers × 1 thread the default.)*
- **Outbox polling scanned the whole table.** The publisher's pending-rows query had no matching index. At 83,041 rows each poll took 48 ms, every 100 ms while idle, which is why PostgreSQL used CPU with no traffic and why later runs got slower. Migration `V3__outbox_pending_index.sql` adds a partial index on pending rows; the same poll now takes 0.04 ms.
- **The journal-balance check scanned all postings.** The deferred trigger that verifies each journal at commit sums postings by `journal_id`, which had no index. On about 184,000 postings each check took 7–30 ms, and 200 card issues took 10.5 s. Migration `V4__postings_journal_index.sql` adds the index: each check now takes 0.13–0.40 ms, and 200 card issues took 4.2 s (busy host, indicative).
- **Tried and not adopted.** Calling the scorer before opening the authorization transaction would stop the scorer wait from holding a pooled connection and the card-row lock. A test confirmed that the current code does hold the card lock while scoring. But an interleaved A/B at 250/s could not separate the two variants, because both degraded with database growth and host load. Without a clean result the payment path was left as it was.
- **Tests:** Gradle 21 (2 new index-plan tests), pytest 22 passed and 2 skipped (1 new thread-cap test), Ruff clean.

## Full scored path under load, 22 October 2026

The whole packaged stack ran (`make up`): PostgreSQL 16, Redis 7.4, Kafka 3.9.1, the Kotlin API with `PAYGUARD_MODEL_MODE=enforce`, the outbox publisher, the Python ONNX scorer (one uvicorn process), the feature and case consumers, the case API and the console. k6 2.3.0 ran natively on the same Apple M3 Pro (18 GiB; Docker Desktop with 11.67 GiB) using the new mixed workload `bench/load_full.js`:
- one fresh card per authorization, each on its own device and usual merchant category;
- amounts from SGD 1.20 to 800, and merchant risk from 0.05 to 0.9;
- about 3% abroad, plus 4% small-amount bursts on one card from a new device.

Each run lasted 15 seconds, with card setup excluded from timing. "Cold" means the API and scorer containers were restarted just before the run. The rules-only rows used the same workload and the same running stream, with only the API's model mode switched off. Summary: [`bench/full_path_load_2026-10-22.json`](bench/full_path_load_2026-10-22.json); raw k6 summaries: [`bench/full_path_k6/`](bench/full_path_k6/).

| Mode | Offered | Completed | Dropped | p50 | p95 | p99 | Rules fallback | Queues drained after run | Cases opened |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Scored, cold | 100/s | 1,501 | 0 | 10.0 ms | 20.3 ms | 33.2 ms | 0 | ≈2 s | 823 |
| Scored, warm | 100/s | 1,500 | 0 | 8.7 ms | 20.3 ms | 42.0 ms | 2 (0.1%) | ≈3 s | 821 |
| Scored, warm | 250/s | 3,751 | 0 | 16.2 ms | 52.5 ms | 69.0 ms | 114 (3.0%) | ≈6 s | 1,986 |
| Scored, warm | 500/s | 5,798 | **1,703** | **1,254 ms** | 1,653 ms | 1,944 ms | **4,005 (69%)** | ≈9 s | 979 |
| Rules only | 100/s | 1,501 | 0 | 1.8 ms | 3.0 ms | 4.3 ms | – | ≈2 s | 0 |
| Rules only | 250/s | 3,750 | 0 | 1.6 ms | 2.6 ms | 4.3 ms | – | ≈3 s | 0 |
| Rules only | 500/s | 7,501 | 0 | 1.5 ms | 3.4 ms | 15.7 ms | – | ≈3 s | 0 |

No run had an HTTP or authorization error. The scored path handled 250/s with a p99 of 69 ms and 3% fallback. At 500/s it saturated: requests queued behind the single scorer process, 69% of completed authorizations fell back to rules after the 50 ms scorer limit, latency rose above a second, and k6 dropped 1,703 of 7,501 scheduled iterations because no virtual user was free. Rules-only on the same workload handled 500/s at 3.4 ms p95, so the scorer, not PostgreSQL or Kafka, set the ceiling. In every run the outbox, feature consumer and case consumer caught up within about 10 s of the run ending (polled every few seconds, so these times are approximate). Cases open only from a model score, so rules-only runs opened none.

The decline share (58% at 100/s) comes from this synthetic workload and model, not from any fraud rate. Two earlier workload designs gave cards several purchases seconds apart, which the synthetic model treats as near-certain fraud (85–98% declined). They were discarded before these measurements. These are single runs on one machine. They are not comparable with the 11 October rules-only runs below, which used a different script, an older k6 and a paused stream.

## Analyst identity, review history and shared case store, 20 October 2026 (evening)

All data here is synthetic seeded events. Docker was not used, and the Kotlin API was unchanged, so the 19 Gradle tests were not rerun.

- **Python tests.** `pytest` passed **21 tests with 2 skipped**, up from 9, and Ruff passed. Seven governance tests cover the role rules (an `analyst` may view and draft but cannot review, read or purge the audit trail), a lead's decision being recorded once with history and audit rows, no re-drafting after review, audited reads, re-ingestion not reopening a case, the retention floor, and an old SQLite file gaining the new columns. Five API tests show that local mode ignores a name sent in the request body, that proxy mode answers 401 for a missing or wrong token (or no configured token) and 403 for an unknown role or missing user, that an analyst gets 403 on review and audit, and that a second review gets 400 and an unknown case 404.
- **PostgreSQL (opt-in, 2 tests).** A disposable PostgreSQL 18.4 cluster was started from the Homebrew binaries, with its data in a temporary folder and listening only on 127.0.0.1:55433. Both tests passed: the store survives reopening with its history and audit trail, and when two store instances review the same case concurrently, exactly one review is recorded. The race test passed 5 of 5 repeated runs. The cluster was then stopped and deleted, and the everyday PostgreSQL on port 5432 was not touched. `psycopg` 3.3.6 is the new optional `postgres` extra.
- **Frontend.** The console no longer has an analyst-name field. It shows "Recording as *name* (*role*)" from `GET /me`, disables the review buttons for `analyst`, and lists the review history. Vitest passed **3 tests** (one new) and `npm run build` passed.
- **Headless-Chrome case review: 10/10** ([evidence](bench/case_review_browser.json), since overwritten by the 23 October rerun, also 10/10). This used Chrome 155.0.8059.85 and Playwright 1.64.0, the new optional `browser` extra. The case API ran in proxy mode behind the Vite dev proxy, with browser-set headers standing in for an authenticating proxy, a disposable SQLite store, and Ollama off, so the rules fallback wrote the draft. Without headers the console showed the 401 message and no cases. The analyst drafted a case whose four citations (`auth_small_0` to `auth_small_3`) all appear in its evidence list, and saw disabled review buttons and no name field. The lead's approval appeared as "APPROVED by lee (lead)" with the note, after which the buttons disappeared. The audit trail named `ana` for `draft_saved` and `lee` for `review_recorded`, a second review was refused, and the analyst got 403 on `/audit`.
- **Not done at that point.** No real identity provider or proxy, and the packaged Compose stack still used SQLite and local mode (both added on 23 October; see above). There was no full scored-path load test at that point (it was run on 22 October; see above).

## Settlement integrity audit and synthetic settlement fixture, 20 October 2026

`./gradlew test` (Java 21.0.12.1, Gradle 9.7.1, PostgreSQL 16 through Testcontainers using the cached `postgres:16` image) passed **19 tests, 0 skipped**, up from 13. The six new tests cover the capture-to-journal audit:
- a clean capture is reported as posted;
- a capture missing from **both** its journal and the network file is reported as `MISSING_JOURNAL`;
- duplicate capture journals are flagged;
- a wrong-currency journal is flagged and never counted as settled;
- an amount mismatch is caught even when the network row agrees with the posting;
- the full synthetic fixture runs through the reconciler without the harness reading labels.

The audit is available as `GET /v1/settlements/integrity?date=…` and in every reconcile report. Python `pytest` passed **9 tests**, two of them new fixture tests. The frontend passed 2 Vitest tests, one of them a new journal-audit panel check, and the build passed.

The fixture `payguard-settlement-synthetic-v1` (seed 20261020, settlement date 2026-01-15) is generated by `fraud/src/payguard_fraud/settlement_fixture.py` from its own case table, not from PayGuard's sample endpoint. It has 51 ledger captures with injected journal faults, 51 network rows and 105 labels kept in a separate file the reconciler never reads. A regeneration on 20 October produced byte-identical CSV files. Scoring the harness output gave **105/105 labels correct**, with 0 unexpected predictions:
- 46 discrepancy positives, all flagged with the exact class;
- 59 clean negatives, with 0 false discrepancies;
- every class correct, including 6 `MISSING_JOURNAL` (3 of them also absent from the network file), 3 duplicate-journal, 3 wrong-currency and 6 journal-amount-mismatch cases.

The output and score are in [`bench/settlement_fixture/reconciler_output.json`](bench/settlement_fixture/reconciler_output.json) and [`bench/settlement_fixture/score.json`](bench/settlement_fixture/score.json). **Limits:** the same author wrote the case specification and the reconciler, and the labels follow by construction. The score shows that the code implements the documented classification on inputs it did not generate. It is not real card-network evidence, and the fixture is not independent real data.

**Remote CI (public snapshot only).** GitHub Actions run [39288317832](https://github.com/anir2212/payguard/actions/runs/39288317832) for public PR #2 (commit `3fcdeb0c`) passed its `kotlin`, `python`, `frontend` and `images` jobs on 19 October 2026 (UTC). That run is of the public snapshot repository, before the settlement audit was added; it does not cover these changes.

## Kotlin ledger and API

On macOS arm64, Java 17, Gradle 9.7.1, and PostgreSQL 16, the 15 October 2026 offline `./gradlew test` run passed **13 tests**: five domain/property tests and eight PostgreSQL integration tests. The original twelve cover scoring-mode/fallback, settlement classifications, concurrent company limits, and payment lifecycle. The added test checks the journal-backed settlement source. Property checks include 200 FX values and 250 randomized debit/credit pairs. A seeded integration test executed 40 authorization → partial capture → final capture sequences, with refunds on 20, and found no journal with fewer than two postings or a nonzero posting sum. A direct SQL insert of an unbalanced journal failed at commit. These are local tests, not a proof for all schedules, overflow conditions, or failures.

A separate live Ktor REST smoke issued one synthetic card, activated it, approved an SGD 1,250-minor-unit authorization, captured it, and read an available balance of SGD 8,750 minor units from an initial SGD 10,000. `/openapi.yaml` returned HTTP 200.

### k6 authorization throughput (rules-only, 11 October)

Measured on an **Apple M3 Pro with 18 GiB host memory**, macOS 15.3.1, Java 17, PostgreSQL 16 in Docker. The Kotlin API ran in **rules-only (`PAYGUARD_MODEL_MODE=off`)** mode. Kafka, Redis, Grafana, and Prometheus were paused; the PostgreSQL outbox still wrote events, but its publisher was paused. Each k6 run used a 15-second constant-arrival-rate target and **fresh synthetic cards** with velocity controls raised for load testing. Card setup traffic is excluded from the custom `auth_duration` trend. Raw summaries are in [`bench/`](bench/).

| Offered rate | Fresh cards | Completed auths | Auth p50 | Auth p95 | Auth p99 | Auth errors | Dropped iterations |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100/s | 50 | 1,501 | 5.583 ms | 7.826 ms | 9.344 ms | 0 | 0 |
| 500/s | 100 | 7,501 | 2.994 ms | 6.077 ms | 9.235 ms | 0 | 0 |

The achieved counts match the scheduled iterations over 15 seconds, allowing for one boundary iteration. The 500/s latency is lower because these are separate runs with different card counts and a warmer JVM/database; it is **not evidence that higher load improves latency**. Neither run measures synchronous fraud scoring, Kafka publication, or a production network.

An earlier 100/s run under PostgreSQL `SERIALIZABLE` isolation produced one serialization failure; a second run produced 17. Those raw summaries are preserved as `k6_100_before_fix.json` and `k6_100_serializable.json`. The implementation now uses `READ COMMITTED` with explicit card-row locks, and a company-row lock when company limits apply. A concurrent two-card integration test checks that a shared company limit allows exactly one of two competing authorizations. The successful table above is from the corrected implementation.

## Fraud model and streaming results

All model values below were produced by the checked-in training/evaluation scripts and raw JSON reports in [`bench/`](bench/). Features use only the current request and prior card history; the test split is later in time than training and validation. The primary dataset is **synthetic and intentionally learnable**. Its results do not establish real-world fraud performance.

| Synthetic held-out test (15,560 rows; 830 fraud) | Logistic baseline | LightGBM |
|---|---:|---:|
| PR-AUC | 0.9331 | 0.9574 |
| Brier score | 0.00871 | 0.00525 |
| Recall at validation-selected cost threshold | 93.37% | 92.17% |
| False-positive rate at that threshold | 2.97% | 0.319% |
| Fraud amount-weighted recall | 95.26% | 93.00% |
| Illustrative total cost in simulated minor units | 1,071,841 | 1,087,206 |

The logistic baseline has a slightly lower cost under the **illustrative** cost assumptions even though LightGBM has higher PR-AUC. The service uses the LightGBM threshold of 0.1 as a demonstration choice, not a claim of optimal business cost. Validation-selected thresholds targeting 0.5% or 1% FPR did **not** maintain those rates on the later test split: LightGBM reached 2.315% on either target. The raw report preserves these values rather than hiding the shift.

For the [OpenML 43627 public benchmark](data/SOURCES.md), the later held-out test has 56,962 rows and 75 frauds. Logistic PR-AUC was **0.7614**, LightGBM PR-AUC **0.7733**. The public set has anonymized features and a different feature contract, so its model is separate from the online synthetic model. Its `Amount` units are unspecified; the amount-weighted and illustrative cost fields in the raw JSON are **dataset-unit calculations, not dollars or currency**. The public report also shows threshold drift between validation and test.

The scorer Docker image rebuilds the synthetic model on **Linux ARM64** from the same locked Python dependencies. Its held-out LightGBM PR-AUC was **0.9589** and the validation-selected threshold was **0.09449**, compared with **0.9574** and **0.1** on macOS ARM64. Native LightGBM training and ONNX conversion vary across these platforms; the Linux image's maximum calibrated ONNX difference was **0.00316** over 1,000 checks, within the scripted 0.01 tolerance but larger than the macOS result. The image uses its **own** generated model, threshold, baseline, and export checks. Do not mix macOS model metrics with the Linux image; see [`synthetic_model_linux_results.json`](bench/synthetic_model_linux_results.json) and [`onnx_linux_results.json`](bench/onnx_linux_results.json).

ONNX export checked 1,000 rows: maximum raw probability difference from native LightGBM was **0.000748** and maximum calibrated difference was **0.00000575**. In-process, single-row ONNX-only p95 was **0.007834 ms**. A 200-request sequential localhost HTTP rerun with Prometheus instrumentation, including Redis lookup, feature creation, ONNX, calibration, and reason codes, measured **4.340 ms p50, 6.506 ms p95, 8.863 ms p99**. These are warm local measurements; they do not include concurrent load or the Kotlin auth path. The Kotlin caller sets a 50 ms scoring timeout and falls back to rules on scorer failure; its mode behaviour is covered by a service test. In a live smoke after a scorer restart, the first request took the rules fallback while the model was cold; the next request was declined by the warmed model.

The latest packaged [`demo.py`](fraud/src/payguard_fraud/demo.py) end-to-end run issued a synthetic card, seeded 20 prior normal events, then sent eight tiny authorizations through Kotlin → PostgreSQL outbox → Kafka → Redis. The first request used the bounded **rules fallback** while the model was cold and was approved; the next **seven were declined by the model**, starting at transaction index 1. Kotlin API times were **11.33–108.76 ms** and Kafka-to-Redis observation took **63.91–148.41 ms** after each response. The final event opened a case with a cited `card_testing` Ollama draft pending analyst review. These eight samples are a smoke test, not a throughput benchmark. See [`burst_results.json`](bench/burst_results.json).

## Investigation agent

The LangGraph flow retrieves synthetic case evidence through five read-only tools, requests a local Ollama classification, validates the pattern/action against observed signals, attaches only transaction IDs from retrieved evidence, and returns a recommendation with `PENDING_ANALYST` status. On **40 generated template cases** (30 fraud, 10 benign), the full guarded workflow had **40/40 template pattern matches, 40/40 action matches, and zero invented cited IDs**. The 0.5B local model produced **12 accepted drafts**; **28 used the deterministic rules fallback**. These are workflow safety checks against hand-built labels, **not independent LLM accuracy or analyst agreement**. See [`case_eval_ollama_results.json`](bench/case_eval_ollama_results.json).

In the 11 October packaged run, a Kafka case consumer ingested the end-to-end burst events into a local SQLite queue and opened cases (the packaged stack has used PostgreSQL for cases since 23 October). The analyst API generated a cited `card_testing` draft for the final burst event using observed timestamps and amounts, with `draftSource=ollama` and `approvalStatus=PENDING_ANALYST`. Analyst approval records a review decision only; it does not execute a card freeze or customer contact.

## Settlement reconciliation

The Kotlin reconciliation service compares a strict three-column synthetic network CSV with the merchant-clearing **journal postings** for captures on a UTC date. Its PostgreSQL integration tests exercise matching, duplicate network rows, amount mismatch, unknown capture IDs, and captures missing from the network file. On 15 October, a regression test inserted one capture record without a journal and another whose balanced journal credited 650 minor units while capture metadata said 700. The service classified a network row for the first as `MISSING_LEDGER`; for the second, it reported `AMOUNT_MISMATCH` with expected amount 650 and observed amount 700. The full 13-test Gradle suite passed, and Testcontainers stopped its PostgreSQL and cleanup containers. This checks that the comparison reads posted money instead of trusting capture metadata; it does not detect a capture missing from both the ledger and network file or prove a real network feed.

An earlier live API smoke generated and reconciled a sample containing one captured SGD 1,250-minor-unit transaction: **1 matched, 0 discrepancies**. See [`settlement_sample.csv`](bench/settlement_sample.csv) and [`settlement_report.json`](bench/settlement_report.json). The sample file is generated from the same local ledger, so it is a functional smoke rather than an independent network feed.

## Observability and console

The React console built with TypeScript/Vite. In the 11 October packaged smoke, the Nginx console and its reverse proxy served HTTP 200 for the page, recent authorization events, and cases; since 23 October those requests need a signed-in session at the gateway. The optional Prometheus/Grafana profile started from locally cached digest-pinned images; Prometheus reported both Kotlin and scoring scrape targets **up**, and Grafana's API listed the provisioned PayGuard dashboard. A synthetic pair of authorizations incremented `APPROVED=1`, `DECLINED=1`, `RULES_FALLBACK=1`, and `MODEL_DECLINE=1` counters. The scoring API exposes duration and score histograms plus a PSI gauge after 100 scores. A 200-request benchmark using one synthetic card produced a high PSI; this intentionally narrow traffic mix is not a representative drift assessment.

The Kotlin API, locked Linux scoring, and console Docker images built locally. The frontend's analyst review flow passed its Vitest/React Testing Library check, and the TypeScript/Vite build passed. At that time the GitHub Actions workflow was authored but **had not run remotely**; see the 20 October note above for the later public-snapshot run. The local observability start was verified here.
