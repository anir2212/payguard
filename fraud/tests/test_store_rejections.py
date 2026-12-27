"""Events that parse but whose content the store refuses go to the dead-letter topic.

Before this, such an event raised out of the batch and halted the consumer with its
offset uncommitted, so a restart re-read it and halted again. The Kafka clients are
the fakes from ``test_dead_letter``. The PostgreSQL case is opt-in, as in
``test_case_store_postgres``.
"""

from __future__ import annotations

import json
import os
import random
import string
from pathlib import Path

import pytest
from test_dead_letter import Kafka, Message, good, install

from payguard_fraud import case_stream, dead_letter, feature_stream
from payguard_fraud.case_store import CaseStore

DSN = os.getenv("PAYGUARD_TEST_PG_DSN", "")


def event(offset: int, auth_id: str | None = None, card_id: str = "card_1") -> Message:
    """A record that passes both consumers' parsers, built as raw JSON text."""
    request = {"authId": auth_id or f"auth_{offset}", "cardId": card_id, "merchantId": "m1",
               "mcc": "5411", "amountMinor": 1000, "deviceId": "d1"}
    return Message(json.dumps({"request": request, "result": {"modelScore": 0.5},
                               "timestamp": "2026-12-17T03:00:00Z"}).encode(), offset=offset)


def surrogate(offset: int) -> Message:
    # json.dumps escapes the lone surrogate, so the bytes are valid JSON and UTF-8.
    return event(offset, auth_id="auth_\ud800")


def stored_ids(store: CaseStore) -> list[str]:
    with store._tx() as db:
        return [row["auth_id"] for row in db.execute("SELECT auth_id FROM events ORDER BY 1")]


def writer(monkeypatch) -> tuple[Kafka, dead_letter.DeadLetterWriter]:
    kafka = Kafka()
    monkeypatch.setattr(dead_letter, "Producer", kafka.producer)
    return kafka, dead_letter.DeadLetterWriter("unused:9092", "case_stream")


def test_parsed_events_the_store_cannot_encode_are_dead_lettered(tmp_path: Path,
                                                                 monkeypatch) -> None:
    store = CaseStore(tmp_path / "cases.sqlite")
    batch = [event(0), surrogate(1), event(2)]
    assert case_stream.parse_event(batch[1].value()), "the record parses"
    kafka, dlq = writer(monkeypatch)

    assert case_stream.store_batch(store, batch, dead_letters=dlq) == 1
    assert stored_ids(store) == ["auth_0", "auth_2"]
    [record] = kafka.sent
    assert record["value"] == batch[1].value()
    assert record["headers"]["dlq.error.class"] == b"UnicodeEncodeError"
    assert record["headers"]["dlq.original.offset"] == b"1"


def test_a_failed_write_for_a_store_rejection_still_halts(tmp_path: Path, monkeypatch) -> None:
    store = CaseStore(tmp_path / "cases.sqlite")
    kafka, dlq = writer(monkeypatch)
    kafka.ack = "timeout"
    with pytest.raises(dead_letter.DeadLetterError):
        case_stream.store_batch(store, [event(0), surrogate(1), event(2)], dead_letters=dlq)
    assert stored_ids(store) == ["auth_0"], "nothing after the rejected record is stored"


@pytest.mark.parametrize("sqlstate, rejected", [
    ("22021", True),   # character_not_in_repertoire
    ("22P02", True),   # invalid_text_representation
    ("54000", True),   # program_limit_exceeded: index row too large
    ("40P01", False),  # deadlock: retried, never dead-lettered
    ("40001", False),
    ("53100", False),  # disk_full
    ("08006", False),  # connection_failure
    ("42P01", False),  # undefined_table
    ("57P01", False),  # admin_shutdown
])
def test_only_content_errors_count_as_rejections(sqlstate: str, rejected: bool) -> None:
    error = type("PgError", (Exception,), {"sqlstate": sqlstate})("refused")
    assert case_stream.is_record_rejection(error) is rejected


@pytest.mark.parametrize("error", [ValueError("x"), KeyError("x"), RuntimeError("x"),
                                   OSError("x"), TimeoutError("x")])
def test_other_store_errors_are_not_rejections(error: BaseException) -> None:
    assert not case_stream.is_record_rejection(error)
    assert not feature_stream.is_record_rejection(error)


def test_the_feature_consumer_dead_letters_text_redis_cannot_encode(monkeypatch) -> None:
    bad = surrogate(1)
    kafka = Kafka([[event(0), bad, event(2)]])
    observed: list[str] = []

    def observe(item) -> None:
        item.transaction_id.encode()  # What redis-py's strict UTF-8 encoder does.
        observed.append(item.transaction_id)

    install(feature_stream, monkeypatch, kafka, observe)
    with pytest.raises(KeyboardInterrupt):
        feature_stream.main()
    assert observed == ["auth_0", "auth_2"]
    assert [sent["value"] for sent in kafka.sent] == [bad.value()]
    assert kafka.sent[0]["headers"]["dlq.error.class"] == b"UnicodeEncodeError"
    assert kafka.log[-2:] == ["commit", "close"]


def test_valid_events_are_unaffected(tmp_path: Path, monkeypatch) -> None:
    store = CaseStore(tmp_path / "cases.sqlite")
    kafka, dlq = writer(monkeypatch)
    case_stream.store_batch(store, [good(0), good(1)], dead_letters=dlq)
    assert stored_ids(store) == ["auth_0", "auth_1"] and kafka.sent == []


@pytest.mark.skipif(not DSN, reason="set PAYGUARD_TEST_PG_DSN to run")
def test_postgres_rejections_are_dead_lettered_and_the_batch_completes(monkeypatch) -> None:
    import psycopg

    if "payguard_cases_it" not in DSN:
        pytest.fail("refusing to drop tables outside a payguard_cases_it database")
    with psycopg.connect(DSN, autocommit=True) as db:
        db.execute("DROP TABLE IF EXISTS case_audit, case_reviews, cases, events, "
                   "case_store_migrations")
    store = CaseStore(dsn=DSN)
    rng = random.Random(27)
    wide = "".join(rng.choice(string.ascii_letters + string.digits) for _ in range(9000))
    batch = [event(0), event(1, auth_id="auth_\x00"), surrogate(2),
             event(3, card_id=wide), event(4)]
    kafka, dlq = writer(monkeypatch)

    assert case_stream.store_batch(store, batch, dead_letters=dlq) == 1
    assert stored_ids(store) == ["auth_0", "auth_4"]
    headers = [sent["headers"] for sent in kafka.sent]
    assert [h["dlq.original.offset"] for h in headers] == [b"1", b"2", b"3"]
    assert [h["dlq.error.class"] for h in headers] == [
        b"DataError", b"UnicodeEncodeError", b"ProgramLimitExceeded"]
