# Injected deadlock during sustained load: pre-registered protocol

Committed alone, before any scored run under it. The author chose this scenario and every setting below
after seeing the 11 December failed load run, the inconclusive post-fix re-verification, and the passing
isolated injection check, and after writing the fix all three concern. That bias is why the verdict rules
below — in particular **inconclusive** — are fixed in advance.

## Why this check exists

Three runs have narrowed the question to one thing that is still unanswered.

1. **11 December, sustained load, FAILED.** 18,000 authorizations produced 17,715 case-store event rows:
   **285 events lost**. Cause: a PostgreSQL deadlock (SQLSTATE 40P01) propagated out of `case_stream.main`,
   which had no exception handling, and ended an unsupervised consumer.
2. **Post-fix re-verification, FAILED on C8 and inconclusive about the fix.** No events were lost, but the
   consumer's log was **empty**: no retryable conflict ever reached it, so the clean result could not be
   credited to the repair.
3. **Isolated injection, PASSED.** A deliberately induced deadlock hit the consumer, the retry fired, the
   batch succeeded on attempt 2, nothing was lost and the process survived — but with a **single message**
   and no concurrent load.

So the retry demonstrably works **in isolation**. What remains unknown is whether it holds **under the
sustained concurrent load that produced the original failure**, where batches are large, the analyst phase
writes to the same tables, and a retry replays a whole batch rather than one message.

## Question

Under the same sustained load that lost 285 events, when a deadlock is deliberately driven into the case
consumer, does it retry, lose nothing, and stay alive?

## What this is explicitly not

- **Not a capacity, throughput or latency check.** The host is shared and the load generator runs on the
  machine under test. No rate or latency conclusion may be drawn, exactly as in the original protocol.
- **Not a re-score of the 11 December run.** That run keeps its own failed result under its own protocol.
  This is a separate question with its own verdict.
- **Not a claim of exactly-once delivery.** At-least-once plus an idempotent `observe` is the design, and a
  batch retry re-storing already-stored rows is expected and correct.

## Set-up and workload

**Identical to `CASE_STORE_LOAD_PROTOCOL.md`**, incorporated by reference and not restated or altered:
the same disposable `p09load` project and ports, cached images only, the same model and threshold, the
same 3,000-card set-up, 300-request warm-up, **100/s offered for 180 seconds (18,000 scheduled)**, twin
pairs, concurrent analyst phase, post-window replays, 120-second drain, the same 20,000-request and
200,000-row caps, and the same **8.5 GiB** disk abort. Changing any of it would break comparability with
the run that failed, and is forbidden.

Two additions, and nothing else:

- **The injection.** The deadlock induction already proven in `CASE_STORE_DEADLOCK_INJECTION_PROTOCOL.md`
  is driven **during the scored window**, against the consumer, using the same real lock-cycle mechanism —
  not a simulated exception. It is attempted repeatedly until the consumer is the victim at least once, or
  until the scored window ends.
- **The consumer's stderr is captured to a file.** That log is the primary evidence for I1 and its absence
  is what made the re-verification worthless.

## Pass criteria

The **same C1–C10** as the original protocol, unchanged and directly comparable, **plus**:

- **L1 — the consumer was genuinely the victim at least once during the scored window.** Its own captured
  log records SQLSTATE 40P01 or 40001. A `pg_stat_database` counter is **not** sufficient: it is
  database-wide and cannot attribute a deadlock to a client.
- **L2 — the retry fired and a later attempt succeeded**, shown in the same log.
- **L3 — the consumer survived**: the same process id before and after the scored window, so it neither
  died nor was restarted.

C3 — nothing lost, nothing orphaned — is the criterion that failed on 11 December and is the one that
matters most here.

## Verdicts

- **pass** — C1–C10 hold **and** L1–L3 hold.
- **fail** — any criterion does not hold once L1 is satisfied. In particular, **if the consumer is made the
  victim under load and events are then lost, the fix does not survive load and that is reported plainly
  as a failure of the fix.** That is the outcome this check exists to be able to find.
- **inconclusive** — **L1 was not achieved**: no injection made the consumer the victim during the scored
  window. This is **not** a pass, however clean C1–C10 look. It would mean this run says no more than the
  re-verification did.

### One documented exception, fixed in advance

**C8** requires that the case store "did not deadlock or leak connections". This check **deliberately
causes** a deadlock, so C8 cannot hold by construction. C8 is therefore recorded as **expected-to-fail**
and is **excluded from the pass/fail decision**, provided L1 shows the deadlock was the injected one. Its
measured value is still reported. No other criterion is waived, and this exception is declared here,
before any run, precisely so it cannot be invented afterwards to explain away a failure.

## When a run is invalid rather than failed

A service fails to start, an image is missing, a port is occupied, the consumer's log cannot be captured,
the evidence file for the label already exists, or free disk reaches 8.5 GiB. Invalid attempts are saved
under their own label and may be retried without changing any criterion here.

## Runs

The **first attempt that reaches a scored verdict** — pass, fail or inconclusive — **is the result**. It is
not repeated to obtain a different one. Injection attempts in which the injector rather than the consumer
was the victim are not scored verdicts; their count is recorded.

## Limits that apply whatever the outcome

One laptop, synthetic cards, companies and authorizations, no real fraud labels, no real network, and no
sign-in path, so no identity claim. The seven-year audit retention figure remains a placeholder. A pass
shows that one induced deadlock was absorbed without loss under this workload on this host; it does not
establish behaviour under many simultaneous conflicts, under a conflict outliving the attempt budget, or
under a non-retryable fault, and it says nothing about alerting or about bounding a crash loop, neither of
which exists.
