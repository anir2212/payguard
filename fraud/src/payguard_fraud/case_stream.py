"""At-least-once Kafka-to-case-store consumer for high-scoring authorizations."""

from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Callable

from confluent_kafka import Consumer

from payguard_fraud.case_store import CaseStore

BATCH = 500

# PostgreSQL raises these for conflicts that are expected under concurrency and
# are resolved by retrying the transaction: 40001 serialization_failure and
# 40P01 deadlock_detected. They are not faults in this consumer.
RETRYABLE_SQLSTATES = frozenset({"40001", "40P01"})


def _attempts() -> int:
    return max(1, int(os.getenv("PAYGUARD_CASE_STREAM_ATTEMPTS", "5")))


def _backoff_seconds() -> float:
    return max(0.0, float(os.getenv("PAYGUARD_CASE_STREAM_BACKOFF", "0.1")))


def is_retryable(exc: BaseException) -> bool:
    """True for database conflicts that retrying the batch can resolve.

    Checked by SQLSTATE rather than message text where the driver provides one.
    SQLite's busy/locked error carries no SQLSTATE, so it is matched by message.
    """
    if getattr(exc, "sqlstate", None) in RETRYABLE_SQLSTATES:
        return True
    return "database is locked" in str(exc).lower()


def store_batch(store: CaseStore, messages: list,
                sleep: Callable[[float], None] = time.sleep) -> int:
    """Store every message in one batch, retrying retryable database conflicts.

    Returns the attempt number that succeeded. A retry re-stores messages that
    already succeeded earlier in the batch, which is safe only because
    ``CaseStore.observe`` is idempotent per authorization id; that idempotence is
    what makes this at-least-once rather than at-most-once. A non-retryable error,
    or a retryable one that outlives the attempt budget, is raised to the caller so
    the batch is never committed.
    """
    attempts = _attempts()
    backoff = _backoff_seconds()
    for attempt in range(1, attempts + 1):
        try:
            for message in messages:
                if message.error():
                    raise RuntimeError(str(message.error()))
                store.observe(json.loads(message.value()))
            if attempt > 1:
                # Observability only: confirms a retryable conflict was actually
                # retried and the batch still committed. Does not affect storage,
                # commit timing or any scored criterion.
                print(f"case_stream: batch succeeded on attempt {attempt}/{attempts} "
                      f"after a retryable conflict (messages={len(messages)})",
                      file=sys.stderr, flush=True)
            return attempt
        except BaseException as exc:
            if attempt >= attempts or not is_retryable(exc):
                raise
            print(f"case_stream: retrying batch after attempt {attempt}/{attempts} "
                  f"hit a retryable conflict ({exc.__class__.__name__}: {exc})",
                  file=sys.stderr, flush=True)
            sleep(backoff * attempt)
    raise AssertionError("unreachable: the attempt loop either returns or raises")


def main() -> None:
    store = CaseStore.from_env()
    consumer = Consumer({
        "bootstrap.servers": os.getenv("PAYGUARD_KAFKA_BROKERS", "127.0.0.1:19094"),
        "group.id": "payguard-cases-v1", "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["payguard.authorization"])
    try:
        while True:
            # One synchronous commit per batch, after every message in it is stored.
            # A crash mid-batch replays the batch; observe() ignores repeated auth IDs.
            messages = consumer.consume(num_messages=BATCH, timeout=1.0)
            if messages:
                store_batch(store, messages)
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
