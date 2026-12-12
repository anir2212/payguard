# Post-fix re-verification of the PostgreSQL case-store load check: pre-registered protocol

Committed alone, before any scored run under it. The author chose this scenario and every setting below
after seeing the 11 December failed run and after writing the fix it tests, which is the obvious bias in
this check and is why the inconclusive rule in "Verdicts" exists.

## What this check is, and what it is explicitly not

It re-runs the **same workload** as `CASE_STORE_LOAD_PROTOCOL.md` against the **fixed** code, to ask
whether the defect that run found still occurs. It is:

- **Not a replacement for that run.** The 11 December run at `bench/case_store_load/first_2026-12-11.json`
  **failed** and remains the first scored result of its own protocol. Nothing here revises it.
- **Not a capacity, throughput or latency claim**, for the same reasons as before: the host is shared and
  the load generator runs on the machine under test.
- **Not proof that the fix is correct in general.** See "Verdicts".

## What the earlier run found, and what was changed

The earlier run failed C3, C4 and C8: **17,715** case-store event rows against **18,000** authorizations
(**285 missing**, 0 orphaned), the same 285 cases missing, one recorded deadlock and an unhealthy
`cases_worker`. Diagnosis: `case_stream.main` stored each message with no exception handling, so a
PostgreSQL deadlock — SQLSTATE **40P01**, a normal retryable conflict — propagated out of `main` and
ended an unsupervised process, after which every later event went unconsumed.

Two changes are under test here:

1. `store_batch` retries a whole batch on SQLSTATE **40001**/**40P01** with bounded increasing backoff,
   commits only after the batch is fully stored, and raises non-retryable errors immediately
   (commit `b0d4365`). Batch replay is safe only because `CaseStore.observe` is idempotent per
   authorization id.
2. `restart: unless-stopped` on the 14 long-running Compose services, so a process that dies for any
   other reason comes back (commit `dc44697`).

## Question

With those changes in place, does the same workload still lose case-store events?

## Set-up, workload, row budget and resource guards

**Identical to `CASE_STORE_LOAD_PROTOCOL.md`**, which is incorporated here by reference and is not
restated or altered: same disposable `p09load` Compose project and ports, same cached images, same model
and threshold, same 3,000-card set-up, same 300-request warm-up, same **100/s offered for 180 seconds
(18,000 scheduled)**, same twin pairs, same concurrent analyst phase, same post-window replays, same
120-second drain, same 20,000-request and 200,000-row caps, and the same **8.5 GiB** disk abort. Changing
any of them would make the two runs incomparable and is forbidden under this protocol.

The runner is the same committed `fraud/src/payguard_fraud/case_load_check.py`, invoked with a new
`--label`. The evidence must record the commit the run ran from, and that commit must contain both fixes
above.

## Pass criteria

The **same criteria C1–C10** as the original protocol, unchanged, so the two runs are directly
comparable. The criteria of interest are the three that failed:

- **C3** case-store events: nothing lost, nothing orphaned.
- **C4** cases open exactly for scores at or above the threshold.
- **C8** the case store did not deadlock or leak connections.

## Verdicts, including the one that matters most

- **pass** — every criterion holds **and** the evidence records **at least one** retryable conflict
  encountered and retried during the run. Only then has the repaired path actually been exercised.
- **fail** — any criterion does not hold. Reported as a failure and not retuned away.
- **inconclusive** — every criterion holds but **no retryable conflict occurred at all**
  (`case_deadlocks_delta` is 0 and the consumer recorded no retry). This is **not** a pass.

That third verdict is the point of this protocol. The original failure depended on a deadlock happening;
a clean run in which no deadlock ever happened says nothing about whether the fix works, and calling it a
pass would be the easiest way to fool ourselves. An inconclusive result is reported as inconclusive, and
the honest next step would be a check that **injects** a retryable conflict rather than waiting for one.

## When a run is invalid rather than failed

As in the original protocol: a service fails to start, an image is missing, a port is occupied, the
evidence file for the label already exists, or free disk reaches 8.5 GiB. Invalid attempts are saved
under their own label and may be retried without changing any criterion in this file.

## Runs

The **first attempt that reaches a scored verdict** — pass, fail or inconclusive — **is the result**.
It is not repeated to obtain a different one.

## Limits that apply whatever the outcome

Synthetic cards, companies and authorizations only; no real fraud labels and no real network. No
sign-in path runs, so no identity claim is made. The seven-year audit retention figure remains a
placeholder, not an agreed policy. A pass here means the defect did not recur under this workload on this
host; it does not establish that delivery is exactly-once, that a crash loop is bounded, or that anyone
would be alerted if the consumer began failing on every start — none of which is implemented.
