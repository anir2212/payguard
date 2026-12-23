"""Opt-in checks of the dead-letter path against a real Kafka broker.

Set ``PAYGUARD_TEST_KAFKA_BROKERS`` to a disposable broker with topic auto-creation
disabled, as in Compose (``docker compose --profile stream up -d kafka`` gives
``127.0.0.1:19094``). Each test uses its own uniquely named topics and consumer
group, so nothing on the broker's real topics is read or written.
"""

from __future__ import annotations

import json
import os
import time
import uuid

import pytest

BROKERS = os.getenv("PAYGUARD_TEST_KAFKA_BROKERS", "")
pytestmark = pytest.mark.skipif(not BROKERS, reason="set PAYGUARD_TEST_KAFKA_BROKERS to run")

GOOD = {"timestamp": "2026-10-11T08:00:00Z",
        "request": {"authId": "auth_good", "cardId": "card_1", "merchantId": "shop",
                    "amountMinor": 100, "deviceId": "dev"},
        "result": {"status": "DECLINED", "modelScore": 0.95}}
MALFORMED = b"{not json"


def _create_topic(name: str) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": BROKERS})  # Must outlive the future.
    futures = admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
    futures[name].result(30)


def _produce(topic: str, *values: bytes) -> None:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": BROKERS, "acks": "all"})
    for value in values:
        producer.produce(topic, value=value, key=b"k")
    assert producer.flush(30) == 0


def _consumer(topic: str, group: str):
    from confluent_kafka import Consumer

    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    return consumer


def _take(consumer, count: int) -> list:
    messages: list = []
    deadline = time.monotonic() + 60
    while len(messages) < count and time.monotonic() < deadline:
        messages += [m for m in consumer.consume(num_messages=count - len(messages), timeout=1.0)
                     if m.error() is None]
    assert len(messages) == count
    return messages


def _committed(consumer, topic: str) -> int:
    from confluent_kafka import TopicPartition

    return consumer.committed([TopicPartition(topic, 0)], timeout=30)[0].offset


def test_malformed_record_is_dead_lettered_and_the_consumer_moves_on(tmp_path, monkeypatch):
    from payguard_fraud import dead_letter
    from payguard_fraud.case_store import CaseStore
    from payguard_fraud.case_stream import store_batch

    suffix = uuid.uuid4().hex[:10]
    source, dlq, group = f"it.auth.{suffix}", f"it.auth.{suffix}.dlq", f"it-cases-{suffix}"
    _create_topic(source)
    _create_topic(dlq)
    monkeypatch.setattr(dead_letter, "TOPIC", dlq)
    _produce(source, json.dumps(GOOD).encode(), MALFORMED)

    consumer = _consumer(source, group)
    try:
        messages = _take(consumer, 2)
        store = CaseStore(tmp_path / "cases.sqlite")
        writer = dead_letter.DeadLetterWriter(BROKERS, "case_stream_it")
        store_batch(store, messages, dead_letters=writer)
        consumer.commit(asynchronous=False)
        assert _committed(consumer, source) == 2
    finally:
        consumer.close()
    assert (writer.written, writer.failures) == (1, 0)
    assert store.case("case_auth_good")["status"] == "OPEN"

    reader = _consumer(dlq, f"{group}-dlq")
    try:
        [copy] = _take(reader, 1)
    finally:
        reader.close()
    assert copy.value() == MALFORMED
    headers = {name: value.decode() for name, value in copy.headers()}
    assert headers["dlq.original.topic"] == source
    assert headers["dlq.original.offset"] == "1"
    assert headers["dlq.error.class"] == "JSONDecodeError"


def test_missing_dead_letter_topic_halts_with_the_offset_uncommitted(tmp_path, monkeypatch):
    from payguard_fraud import dead_letter
    from payguard_fraud.case_store import CaseStore
    from payguard_fraud.case_stream import store_batch

    suffix = uuid.uuid4().hex[:10]
    source, group = f"it.auth.{suffix}", f"it-cases-{suffix}"
    _create_topic(source)
    # Never created; the broker must not auto-create it.
    monkeypatch.setattr(dead_letter, "TOPIC", f"it.auth.{suffix}.missing-dlq")
    monkeypatch.setattr(dead_letter, "DELIVERY_TIMEOUT_MS", 3_000)
    monkeypatch.setattr(dead_letter, "FLUSH_TIMEOUT_S", 10.0)
    _produce(source, MALFORMED)

    consumer = _consumer(source, group)
    try:
        messages = _take(consumer, 1)
        writer = dead_letter.DeadLetterWriter(BROKERS, "case_stream_it")
        with pytest.raises(dead_letter.DeadLetterError):
            store_batch(CaseStore(tmp_path / "cases.sqlite"), messages, dead_letters=writer)
        assert _committed(consumer, source) < 0  # Nothing committed for this group.
    finally:
        consumer.close()
    assert (writer.written, writer.failures) == (0, 1)

    # A restarted consumer in the same group gets the same record again.
    again = _consumer(source, group)
    try:
        [replayed] = _take(again, 1)
    finally:
        again.close()
    assert (replayed.offset(), replayed.value()) == (0, MALFORMED)
