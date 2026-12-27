"""At-least-once Kafka-to-case-store consumer for high-scoring authorizations."""

from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from collections.abc import Callable

from confluent_kafka import Consumer

from payguard_fraud.case_store import CaseStore
from payguard_fraud.dead_letter import (
    DeadLetterWriter,
    parse_or_dead_letter,
    start_metrics_from_env,
    store_or_dead_letter,
)

BATCH = 500

# PostgreSQL raises these for conflicts that are expected under concurrency and
# are resolved by retrying the transaction: 40001 serialization_failure and
# 40P01 deadlock_detected. They are not faults in this consumer.
RETRYABLE_SQLSTATES = frozenset({"40001", "40P01"})

# SQLSTATE classes the store returns for a value it will never accept, however often
# the batch is retried: 22 data_exception and 54 program_limit_exceeded (an indexed
# text column longer than an index row can hold). Disk, connection and permission
# errors (53, 08, 42, ...) are not the record's fault and still halt.
REJECTED_SQLSTATE_CLASSES = frozenset({"22", "54"})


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


def is_record_rejection(exc: BaseException) -> bool:
    """True when the store refused this record's content, so a retry cannot succeed.

    Covers text the driver cannot encode (a lone surrogate from a ``\\ud800`` escape),
    psycopg's client-side refusal of a NUL character, which has no SQLSTATE, and the
    SQLSTATE classes above.
    """
    if isinstance(exc, (UnicodeEncodeError, sqlite3.DataError)):
        return True
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate:
        return sqlstate[:2] in REJECTED_SQLSTATE_CLASSES
    psycopg = sys.modules.get("psycopg")  # Imported only by a PostgreSQL store.
    return psycopg is not None and isinstance(exc, psycopg.DataError)


def parse_event(value: bytes) -> dict:
    """The decoded event, checked for the fields ``CaseStore.observe`` needs.

    Deliberately narrower than ``score_api.ScoreRequest``: this consumer has
    never needed ``mcc`` or ``amountMinor`` to store an event.
    """
    payload = json.loads(value)
    request, result = payload["request"], payload["result"]
    required = (request["authId"], request["cardId"], request["merchantId"],
                payload["timestamp"], request.get("deviceId", "device_demo"))
    if not isinstance(result, dict) or not all(isinstance(item, str) for item in required):
        raise TypeError("authorization event has a field of the wrong type")
    return payload


def store_batch(store: CaseStore, messages: list,
                sleep: Callable[[float], None] = time.sleep,
                dead_letters: DeadLetterWriter | None = None) -> int:
    """Store every message in one batch, retrying retryable database conflicts.

    Returns the attempt number that succeeded. A retry re-stores messages that
    already succeeded earlier in the batch, which is safe only because
    ``CaseStore.observe`` is idempotent per authorization id; that idempotence is
    what makes this at-least-once rather than at-most-once. A non-retryable store
    error, or a retryable one that outlives the attempt budget, is raised to the
    caller so the batch is never committed.

    A message that fails to parse or validate, or whose content the store rejects
    (``is_record_rejection``), is written to the dead-letter topic instead, once per
    batch however many attempts follow. If that write fails, ``DeadLetterError`` is
    raised and, again, nothing is committed.
    """
    attempts = _attempts()
    backoff = _backoff_seconds()
    dead_letters = dead_letters or DeadLetterWriter(_brokers(), "case_stream")
    dead_lettered: set[int] = set()  # Batch positions already acknowledged.
    for attempt in range(1, attempts + 1):
        try:
            for index, message in enumerate(messages):
                if message.error():
                    raise RuntimeError(str(message.error()))
                if index in dead_lettered:
                    continue
                payload = parse_or_dead_letter(message, parse_event, dead_letters)
                if payload is None or not store_or_dead_letter(
                        message, store.observe, payload, dead_letters, is_record_rejection):
                    dead_lettered.add(index)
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


def _brokers() -> str:
    return os.getenv("PAYGUARD_KAFKA_BROKERS", "127.0.0.1:19094")


def main() -> None:
    store = CaseStore.from_env()
    consumer = Consumer({
        "bootstrap.servers": _brokers(),
        "group.id": "payguard-cases-v1", "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["payguard.authorization"])
    dead_letters = DeadLetterWriter(_brokers(), "case_stream")
    start_metrics_from_env(dead_letters)
    try:
        while True:
            # One synchronous commit per batch, after every message in it is stored
            # or, if malformed, acknowledged by the dead-letter topic.
            # A crash mid-batch replays the batch; observe() ignores repeated auth IDs.
            messages = consumer.consume(num_messages=BATCH, timeout=1.0)
            if messages:
                store_batch(store, messages, dead_letters=dead_letters)
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
