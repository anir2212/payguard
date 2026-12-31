# What a consumer should do with a message it can never process

A design note, not a protocol and not an implementation. It exists because the choice has data-loss
consequences in every direction and should be made deliberately rather than by whoever next touches the
code.

**Decided on 17 December 2026** (see [Status](#status)). The text up to Status is the note as written
before the decision, and describes the code as it was then.

## How this came up

On 11 December `feature_stream` was found dead. It had crashed on a message published by this
repository's own injected-deadlock checker, which omitted `mcc` — the single `ScoreRequest` field with no
default. The checker's payload is fixed now, and a regression test asserts it satisfies `ScoreRequest`
rather than only `CaseStore.observe`. **That fix removes this instance; it does not remove the class.**

The class is this, and it is verified rather than theorised:

- `feature_stream` validates every message against `ScoreRequest`. A `ValidationError` propagates out of
  its loop, which has no handler around the body, and the process exits.
- `case_stream` is the same shape. Checked directly in the project's own interpreter: `json.loads` on a
  malformed message raises `JSONDecodeError`, and `is_retryable()` returns **False** for it, so
  `store_batch` re-raises. The 11 December retry fix only ever covered *retryable* conflicts.
- Neither can recover unaided. Offsets are committed only after a whole batch succeeds, so the bad
  message's offset is never committed and a restart re-reads and re-crashes on it.
- `restart: unless-stopped`, added the same day, converts a silent permanent death into an **infinite
  crash loop on the same offset**. More visible, but no closer to progress.

So today a single unparseable record halts a consumer permanently. That is the same shape as the failure
that started this whole investigation — 285 authorization events unconsumed behind a dead worker.

## What the project already guarantees

Delivery is **at least once**, and `CaseStore.observe` is idempotent per authorization id
(`INSERT ... ON CONFLICT (auth_id) DO NOTHING`). Replaying a batch is therefore safe and expected. There
is **no dead-letter topic anywhere in the repository**, and the documentation explicitly disclaims
exactly-once delivery and any alerting.

## The three options, with what each actually costs

### A. Skip the message, commit the offset, carry on

Liveness is preserved: one bad record cannot block the 18,000 good ones behind it.

The cost is that an authorization event is **silently dropped**. In a payments case store that is the
precise harm the 285-event failure represented, arrived at deliberately instead of by accident. It is
only defensible with a loud, counted log and a metric, and even then "we threw it away but wrote it
down" is a real decision someone must own.

### B. Route it to a dead-letter topic, commit the offset, carry on

The standard answer, and the only one that preserves both liveness and the data. The message survives for
inspection and can be replayed once the schema fault is fixed.

The cost is that it is **not free**: a new topic, a retention policy, and some person or job that actually
looks at it. A dead-letter topic nobody reads is a landfill that converts a loud failure into a silent
one, which is worse than option A because it feels safe. Nothing in this repository currently consumes
such a topic.

### C. Halt loudly — today's behaviour, made visible

Nothing is ever dropped without a human deciding. Attractive in a financial system.

The cost is that **one malformed record stops all processing indefinitely** — a denial of service from a
single bad write, and with restart policies in place, a crash loop. It also scales badly: the operator
must be present. This is what the system does now, except the "loudly" part is missing, which is how it
went unnoticed for a day.

## Recommendation

**B, with A's behaviour as the configured fallback, and never C unbounded.**

Concretely: retry the batch for genuinely retryable conflicts, as the current fix already does; on a
non-retryable parse or validation failure, publish the offending record to a dead-letter topic and commit
the offset; if no dead-letter topic is configured, skip it, commit, and increment a counted metric with
a log line naming the offset and the reason. Never spin forever on the same offset.

The decisive argument is not elegance, it is that **C is indistinguishable from the original defect**. The
failure this project spent a day diagnosing was a consumer that stopped and left events unprocessed. A
design whose deliberate response to a bad record is "stop and leave events unprocessed" has reproduced
the bug as a feature.

## What must be true before implementing any of this

- A decision on whether dropping an authorization event is ever acceptable, which is the owner's to make
  and is really a policy question, not an engineering one.
- A metric and a log line that make the event visible either way. Without those, A and B both fail
  silently, which is worse than the current loud-but-stuck behaviour.
- A test that injects an unparseable message and asserts the consumer survives and makes progress — the
  direct analogue of the deadlock injection check, which is what finally proved the retry fix.

## Status

**Decided and implemented, 17 December 2026. Checked on a real broker, 24 December 2026.**

The owner chose B with a halt as its only fallback: a non-retryable parse or validation failure is
written to the durable topic `payguard.authorization.dlq`, and if that write fails, processing halts with
no offset commit. The recommendation above to skip and commit when no dead-letter topic is configured
was **not** adopted: nothing is ever skipped.

The code is `fraud/src/payguard_fraud/dead_letter.py`, used by both consumers, and
`fraud/tests/test_dead_letter.py` checks it with fake Kafka clients. The README's
[malformed events](../README.md#malformed-events) section describes operation.

Still open:

- ~~A broker test that publishes an unparseable message and shows the consumer making progress, and a
  second one with the topic missing that shows it halting with the offset unchanged.~~ Added 23 December
  as the opt-in `fraud/tests/test_dead_letter_broker.py`; both passed against the single-node Compose
  Kafka 3.9.1 with auto-creation disabled. They drive `store_batch` and the commit directly, not the
  packaged `main` loops. On 24 December the packaged consumers were checked too, under
  [their own frozen protocol](DLQ_BROKER_CHECK_PROTOCOL.md): both passed on one Kafka broker, with recovery
  once the topic was recreated. See [RESULTS.md](../RESULTS.md).
- Someone or something that reads the topic, an alert on it, a replay tool, and an agreed retention
  period. It keeps records without a time limit for now.
- ~~Events that parse but that the store rejects still halt the consumer, as before.~~ Since 27 December
  an event whose content the store refuses (unencodable text, a NUL character, or SQLSTATE class 22 or
  54 from PostgreSQL) is dead-lettered under the same rule, halting if that write fails. Connection,
  disk and other store errors still halt. Checked with SQLite and one local PostgreSQL 16 container in
  `fraud/tests/test_store_rejections.py`; not run against a broker.
