# Sustained-load functional check of the full authorization path with the PostgreSQL case store: pre-registered protocol

Written and committed on 11 December 2026, before any scored run. Results go in a new dated section of [RESULTS.md](../RESULTS.md), whatever they show. Nothing in this file is a result.

Who chose these settings and what they had seen: the agent implementing this item chose every number below. It had read the whole repository, including **all** prior results — the 11 October rules-only k6 runs, the 22 October full-path ladder, the keep-alive fix, the ~730/s knee, the conditional-TreeSHAP and Kafka-batching A/Bs, the re-measured ~850–925/s best completed rate, the 23 October API profile and packaged sign-in checks — and the learning guide's answers 41 to 41k, including the repeated lesson to keep the load generator off the machine being measured. Before writing this file it also ran a **six-authorization functional smoke** on the set-up below, which produced 6 case-store `events` rows, 1 opened case, 6/6 outbox rows published, one rules draft and one recorded review, and 5 cold-start rules fallbacks. It had seen no sustained-load data from this set-up and no case-store load data of any kind.

## What this check is, and what it is explicitly not

**It is** a functional and correctness check: does the full authorization path — Kotlin API, PostgreSQL ledger, the ONNX scorer, the outbox publisher, Kafka, the Redis feature consumer and the case consumer writing into the **PostgreSQL case store** — stay correct while it is driven concurrently for three minutes? Every earlier load result in `RESULTS.md` used the older SQLite case path, so the PostgreSQL case store has never been under load.

**It is not a capacity, throughput or latency claim, and no number it produces may be read as one.** Three independent reasons, all known before the run:

1. **The host is shared and busy and cannot be made quiet.** Thirteen unrelated containers are running on this Mac (OpsPilot's Grafana, Prometheus, Loki, Tempo, Alertmanager, OTel collector, API, gateway, payments, backups and PostgreSQL; `se-testdb-claude`; `assistant-postgres-1`), and another agent is working concurrently in a different repository.
2. **The load generator runs on the machine being measured**, which this project's own learning guide (answer 41h) names as the thing that invalidates a capacity reading: at 800/s the host had 1–2% idle CPU across all 11 cores, shared by every service *and* the generator.
3. **The second-machine ladder is still outstanding and person-dependent.** "P09 second load machine and retention period" sits in the workspace queue's *waiting for a person or a decision* list. This check does not advance it and does not replace it.

Therefore: the declared rate is set far below the known knee on purpose, the pass criteria below are all correctness invariants, and **no criterion is a latency or throughput threshold**. Timings recorded in the evidence are descriptive only, are labelled as observed on a contended host, and are **not comparable with the dated 22 October ladder** — different host conditions, a different load generator, a different workload mix and a different case backend.

Further non-claims that hold whatever the outcome:

- The **sign-in path is not in this check.** Dex, oauth2-proxy, the nginx gateway and the React console are not running; their images are not on this host and building them is not possible under the disk floor. The case API runs in its documented **local single-identity mode** (`local` auth mode, one `lead`). Nothing here checks or re-checks identity, roles at the gateway, or the 23 October 22/22 and 11/11 results, which keep their original scope.
- This is **not a run of the packaged Compose stack.** PostgreSQL, Redis and Kafka are the real Compose services from `compose.yaml`; the Kotlin API, the outbox publisher, the scorer, the feature consumer, the case consumer and the case API run as host processes from the same source and the same commands.
- All data is **synthetic and labelled synthetic**: invented card tokens, merchants and amounts from this repository's own generator. There are no real fraud labels, no real card network, no external service and no independent validation — those remain blocked inputs.
- The **seven-year audit retention floor remains a placeholder**, not an agreed policy. This check neither tests nor implies a retention decision.

## Question

At a modest, sustained, concurrent offered rate, does the full authorization path with the PostgreSQL case store keep telling the truth? "The truth" means: every answered authorization produces exactly one outbox row, exactly one case-store event row and, when and only when the model score reaches the decline threshold, exactly one case with exactly one `case_opened` audit row; idempotency keys answer identically however often they are replayed and however they race; the ledger stays balanced; and the case store neither deadlocks nor leaks connections while a worker and an analyst API write to it at the same time.

## Set-up

- **Host.** Apple M3 Pro, 11 cores, macOS 15.3.1 (Darwin 24.3.0), shared with the thirteen unrelated containers and the concurrent agent named above. Free disk at the start of the run is recorded in the evidence. The workspace CPU lock (`.agent_locks/cpu.lock`, owner `p09_payguard`) is held for the **whole** scored run; that unrelated containers kept running anyway is recorded in the evidence.
- **Real services, in their own disposable Compose project `p09load`** from this repository's `compose.yaml`, on this repository's own loopback ports: `postgres:16` on 127.0.0.1:15439, `redis:7.4-alpine` on 127.0.0.1:16379, `apache/kafka:3.9.1` on 127.0.0.1:19094, all from images already on the host (nothing is pulled). The `payguard.authorization` topic has 6 partitions and replication factor 1. The `payguard_cases` role and database are created by the repository's own `deploy/cases_db_init.sql` through the `cases-db-init` service. **The everyday PostgreSQL on port 5432 is never touched.**
- **Host processes, same source and same commands as Compose.** Kotlin API from `build/install/payguard/bin/payguard` on 127.0.0.1:8086 with `PAYGUARD_MODEL_MODE=enforce`; the outbox publisher (`com.payguard.service.OutboxMainKt`); the scorer as `uvicorn payguard_fraud.score_api:app --workers 4 --http payguard_fraud.nodelay:NoDelayH11Protocol` with `PAYGUARD_SCORER_THREADS=1` and `PAYGUARD_EXPLAIN=declines` (the Compose defaults); `payguard_fraud.feature_stream`; `payguard_fraud.case_stream` with `PAYGUARD_CASE_DSN` pointing at `payguard_cases`; and `payguard_fraud.case_api` on 127.0.0.1:18087 with the same DSN, in local mode as `load_lead` (`lead`).
- **Model.** The synthetic LightGBM model retrained from this repository's generator with the committed default settings (`--count 60000 --seed 11`) and exported to ONNX on 11 December 2026. Its reported held-out PR-AUC, 0.9574, and its cost threshold, 0.1, reproduce the figures already in `RESULTS.md`. The model is synthetic; nothing about fraud performance is claimed here.
- **Load generator and checker:** `fraud/src/payguard_fraud/case_load_check.py`, Python standard library only for the load itself, `psycopg` for the verification queries. It runs on the same laptop as every service, which is reason 2 above.

## Workload

Deterministic by index, so the same rate and duration send the same requests. The mix follows `bench/load_full.js` in kind (amounts, countries, MCCs, merchant risks, one burst block in 25 at small amounts from a new device) but with its own card pool, so it is **not** the 22 October workload and its numbers are not comparable with it.

- **Set-up phase (not scored, counted in the row budget).** 3,000 synthetic cards across 10 synthetic companies, each issued, activated and given `velocityCount=100000, velocitySeconds=60` controls, so declines come from the model rather than from a velocity rule. 16 threads.
- **Warm-up phase (not scored, counted in the row budget).** 300 authorizations at about 50/s. The six-request smoke showed that each of the four scorer workers falls back to rules on its first request while it loads the model, which is documented behaviour; the warm-up takes those requests out of the scored window. Warm-up results are reported but are excluded from every criterion.
- **Scored window.** **100 authorizations a second, offered, for 180 seconds: 18,000 scheduled requests**, released on a fixed schedule by 24 threads (a late request is still sent, and lateness is recorded). 100/s is about 14% of the 22 October ~730/s knee and about 11% of the re-measured ~850–925/s best completed rate — deliberately far below both, because this is not a capacity run.
  - Each authorization carries its own idempotency key, its own `authId` carrying the run nonce, and a card from the 3,000-card pool.
  - **Twin requests.** Every 180th scheduled request is released as a **pair** of byte-identical requests with the same idempotency key, from two threads at once: 100 pairs, 100 extra requests. These test the idempotency race under load.
- **Analyst phase, concurrent with the scored window.** 2 threads, each repeating: `GET /cases` → `GET /cases/{id}` → `POST /cases/{id}/draft` → `POST /cases/{id}/review`, on open cases the case consumer has just written, with a one-second pause between cycles. Ollama is not running, so drafts take the documented validated rules fallback. This puts analyst reads, drafts, reviews and audit writes on the same PostgreSQL case store at the same time as the consumer's inserts.
- **Post-window phase.** 200 replays of already-used idempotency keys with byte-identical bodies; 50 requests reusing a used key with a changed body; 10 pairs of simultaneous `POST /review` requests on 10 freshly drafted open cases.
- **Drain.** New requests stop; the outbox publisher and both consumers get up to **120 seconds** to drain. Verification runs after the drain.

## Row budget and resource guards

Enforced by the runner, not by hope.

- **Hard cap: 20,000 authorization requests** in the whole run (set-up excluded) and **3,000 cards**. The runner counts every authorization request it sends and stops the scored window the moment the cap is reached. Planned total: 300 warm-up + 18,100 scored + 250 post-window = 18,650.
- **Estimated rows, both databases together: about 160,000, budgeted at 200,000** — ledger: ~3,000 cards, ~3,000 controls, ~3,000 funding journals with ~6,000 postings, ~9,000 set-up idempotency rows, ~18,650 authorization idempotency rows, ~18,400 `auth_attempts`, up to 18,400 `authorizations`, ~18,400 `outbox`; case store: ~18,400 `events`, up to 18,400 `cases`, up to ~19,000 `case_audit`, plus a few hundred `case_reviews`.
- **Disk watchdog.** Free space on `/` is sampled every 5 seconds. **The run aborts immediately if free disk reaches 8.5 GiB**, which is above the 8 GiB workspace floor on purpose. Nothing is ever deleted to make room; an abort is reported.
- **Disposable storage.** The three containers and their three named volumes (`p09load_pgdata`, `p09load_redisdata`, `p09load_kafkadata`) were created for this check and are removed with it afterwards. No unrelated container, volume or image is touched.

## Pass criteria (all must hold)

Checked by SQL over both databases plus the runner's own records. `T` is the set of authorization requests the runner sent in the scored and post-window phases with the run's nonce; "first-time" excludes requests whose idempotency key had already been answered.

- **V1, validity (not a pass criterion — if it fails the run is reported invalid, with its numbers).** At least **1,000 cases** are opened in the case store during the run. Fewer means the case store was barely exercised and the check says little. The expectation from `RESULTS.md` (about 57% of this kind of workload scores at or above 0.1) is far higher; 1,000 is a floor, not a target.
- **C1, every request answered.** Every one of the 18,100 scored-window requests returns HTTP 200 with `status` either `APPROVED` or `DECLINED`. Zero transport failures, zero timeouts (10 s client limit), zero 5xx, zero 4xx.
- **C2, one outbox row each, all published.** The number of `outbox` rows whose payload `authId` carries the run nonce equals the number of distinct `authId`s answered in `T`; no `authId` has two rows; after the drain, zero of those rows have `published_at IS NULL` and zero have `discarded_at` set.
- **C3, nothing lost or orphaned in the case store.** The number of `events` rows whose `auth_id` carries the run nonce equals the number of distinct `authId`s answered in `T`; every such `auth_id` is one the runner sent (no orphan); every `authId` sent has exactly one row (no loss, no duplicate).
- **C4, cases open exactly when the score says so.** The set of `cases.auth_id` with the run nonce equals exactly the set of `authId`s whose answered response had `modelScore >= 0.1` (the threshold read from the model's own `synthetic_results.json`). No case lacks a matching `events` row; no `auth_id` has two cases.
- **C5, replay does not duplicate an audit row.** Exactly one `case_opened` audit row exists per case opened in this run, and every `case_opened` row names a case that exists.
- **C6, idempotency.** The number of `idempotency` rows with `operation='authorize'` and the run nonce equals the number of distinct authorization idempotency keys sent. All 200 identical replays return a response body byte-identical to the first answer for that key. All 50 changed-body reuses return HTTP 400. In each of the 100 twin pairs both requests return HTTP 200 with identical bodies, and the pair leaves exactly one `auth_attempts` row and at most one `authorizations` row for that `authId`.
- **C7, the ledger still balances.** Every `journal_entries` row touched in this run has at least two postings summing to zero in one currency. The count of `authorizations` rows with the run nonce equals the number of distinct first-time `APPROVED` answers; the count of `auth_attempts` rows for the run's cards equals the number of first-time authorization requests answered (a replay must not add an attempt).
- **C8, the case store neither deadlocks nor leaks.** `pg_stat_database.deadlocks` for `payguard_cases` is unchanged from its pre-run value (delta 0). Thirty seconds after the last analyst request, the number of backends connected to `payguard_cases` is no greater than the pre-run baseline plus one. The scorer, both consumers, the case API, the outbox publisher and the API are all still alive and answer `/health` at the end.
- **C9, analyst writes under load.** At least **40** draft-and-review cycles complete. Every case the analyst reviewed has exactly one `case_reviews` row, a non-`OPEN` status and a `review_recorded` audit row. In each of the 10 simultaneous review pairs exactly one request returns 200 and the other returns 400, and exactly one `case_reviews` row exists for that case.
- **C10, the guards held.** The row budget was not exceeded, free disk never reached 8.5 GiB, and the CPU lock was held for the whole scored run.

Observations recorded but **not** scored, because this is not a capacity run: completed rate, latency percentiles, scheduling lateness, the model/fallback/decline mix, ledger-database deadlock and retry counts, and per-phase durations. All are labelled "observed on a contended host; not a capacity, throughput or latency claim; not comparable with the 22 October ladder."

## When a run is invalid rather than failed

Reported as **invalid**, with its numbers, rather than as a pass or a fail, if: V1 fails; or the disk watchdog aborts it; or the set-up phase cannot issue all 3,000 cards; or any service was already dead when the scored window began.

## Runs

- **Shake-down.** Up to two runs of at most 20 seconds of scored window may be used **only** to debug the runner itself. They are not scored, they change no criterion, threshold, rate, duration or budget above, and they are named in the results.
- **`first`: the first scored run is the result.** It runs from the commit current when it starts, which the evidence records together with this file's SHA-256. A failed criterion is reported as a failure and stays in the record. No criterion, threshold or setting in this file may be changed to make a run pass; any later amendment is appended below with its date and reason, and the original text stays.

The runner exits 0 on a pass, 1 on a failure and 2 on an invalid run. It writes `bench/case_store_load/<label>_2026-12-11.json` and **refuses to overwrite an existing evidence file**.

## Limits that apply whatever the outcome

One shared, busy laptop, with the load generator, every service and both databases on it, over loopback, at an offered 100 authorizations a second for three minutes, on synthetic data, with no sign-in path, no console, no real card network, no independent fraud labels and no second machine. A pass shows that this path, with the PostgreSQL case store in it, kept these specific invariants under this specific concurrent load in this one run. It does not show how fast the path can go, it does not replace the second-machine ladder, and it is not a production claim of any kind.
