# Dead-letter path on a real broker: pre-registered protocol

Committed alone, before the checker exists and before any broker run under it. The author wrote this
after reading `dead_letter.py`, both consumers and their fake-client tests, and after the owner's
17 December policy decision. No broker had received a dead-letter record when it was written, so no
broker outcome had been seen. The same author wrote the code under test; that is the main bias, and it
is why the verdicts below are fixed in advance.

## Why this check exists

On 17 December the owner chose the policy for a record a consumer cannot parse or validate: copy it to
`payguard.authorization.dlq` with `acks=all`, commit only after the broker acknowledges the copy, and
halt without committing if the copy fails. Both consumers implement this, but every test so far used fake
Kafka clients. README and RESULTS say plainly that no broker has received a dead-letter record, and that
topic creation, offsets after a halt and restart, and the metrics scrape are unverified. This check runs
the real consumers against a real broker to settle those points, or to show where they do not hold.

## What this is explicitly not

- **Not a load, latency or capacity check.** A handful of records; no rate claim of any kind.
- **Not a durability claim beyond one replica.** The broker has replication factor 1, so `acks=all`
  means one replica acknowledged.
- **Not a test of store or broker errors.** Only parse and validation failures are dead-lettered by
  design; a store error still stops the consumer, and is not exercised here.
- **Not exactly-once.** Delivery is at least once. A duplicate dead-letter copy after a restart is
  allowed by the design and is reported, not failed.

## Set-up

- A disposable Compose project named `p09dlq` from this repository's `compose.yaml`, with fresh volumes.
  Only `postgres`, `redis`, `kafka`, `kafka-init`, `cases-db-init`, `features` and `cases-worker` start.
  The consumers run from the `payguard-score:local` image built from the committed source at the
  checker's commit. The everyday PostgreSQL on port 5432 and every other Compose project are never
  touched.
- The checker produces and reads records with the image's own `confluent_kafka` client in a throwaway
  container on the project network, and reads consumer-group offsets from the broker.
- All records use one fixed key, so they land on one partition in production order.
- Malformed payloads and the key carry fixed sentinel strings, so the logs can be searched for them.
- Free disk is recorded at start and end. The run aborts as **invalid** if free disk falls below 20 GiB
  before the first criterion is evaluated (the workspace's Docker-start gate), and nothing is deleted to
  make room.
- At the end the project is stopped and its volumes are removed (`down -v` on `p09dlq` only, which holds
  nothing but this check's records). The `payguard` project's own volumes are not touched.

## Sequence

**Phase A — topic present.** After both consumers are running, produce in order: a valid event V1, a
record that is not JSON (M1), a JSON record that fails both consumers' validation (M2: `request` lacks
the fields both need and there is no `result`), and a valid event V2.

**Phase B — topic absent.** Delete `payguard.authorization.dlq` through the broker, wait until the broker
no longer lists it, then produce a malformed record M3 and a valid event V3.

**Phase C — topic restored.** Create the topic again with the exact command `make topics` uses, then
wait.

## Pass criteria (all must hold)

- **D1 — topic created by the stack.** Before phase A, `kafka-init` exited 0 and the broker reports
  `payguard.authorization.dlq` with 1 partition and `retention.ms=-1`.
- **D2 — every malformed record copied by each consumer.** After phase A, the dead-letter topic holds
  M1 and M2 from both `feature_stream` and `case_stream`: four records. Each copy's value and key are
  byte-equal to the original, and its headers name the original topic, partition and offset, a
  non-empty error class and the consumer. Nothing else is in the topic.
- **D3 — both moved on.** Within 90 seconds of producing V2, each consumer group's committed offset on
  the partition is past V2, and the case store holds V1 and V2 and neither malformed record.
- **D4 — counters scraped.** Each consumer's metrics endpoint reports
  `payguard_dead_letter_records_total` 2 and `payguard_dead_letter_write_failures_total` 0.
- **D5 — halt without commit.** In phase B, each consumer's log has a `HALT` line naming M3's offset,
  its container has restarted at least once, and while the topic is absent, each group's committed
  offset on the partition is exactly M3's offset (not past it), measured at least 60 seconds after M3
  was produced. V3 is not in the case store at that point.
- **D6 — recovery.** Within 180 seconds of the topic being recreated, the topic holds at least one copy
  of M3 from each consumer, with correct bytes and headers; each group's committed offset is past V3;
  and the case store holds V3. More than one copy per consumer is allowed and reported.
- **D7 — no payload or key in logs.** Neither consumer's captured log contains a sentinel from any
  malformed payload or from the key.

## Verdicts

- **pass** — D1 through D7 all hold.
- **fail** — any criterion does not hold. The first scored run is the result. It is not retuned or rerun
  under this protocol; a fix and a re-check would need a new protocol.
- **invalid** — the stack could not be brought up, the image could not be built, or the disk gate was
  breached, before any criterion was evaluated. An invalid attempt is preserved with its reason and is
  not a failure or a pass. A later attempt after fixing an environment fault is allowed only if no
  criterion was evaluated in the invalid one.

## Evidence

The checker writes `bench/dlq_broker/first_<date>.json` with the commit it ran from, this protocol's
SHA-256, each criterion's measured values, the topic's records (values hex-encoded) with headers, the
committed offsets at each step, the metrics scrapes, restart counts, the consumers' log lines that
mention the dead-letter topic, and free disk at start and end.
