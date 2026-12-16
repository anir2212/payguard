"""A malformed event goes to the dead-letter topic; a failed write halts the consumer.

Owner decision of 17 December 2026 (docs/POISON_MESSAGE_OPTIONS.md). Every Kafka
object here is a fake: these tests check this code's ordering and error handling,
not any behaviour of a real broker.
"""

from __future__ import annotations

import json
import re
import traceback
import urllib.request
from pathlib import Path

import pytest

from payguard_fraud import case_stream, dead_letter, feature_stream

SECRET = "card_SENSITIVE_4111"
MODULES = [case_stream, feature_stream]


class Message:
    def __init__(self, raw: bytes | None, offset: int = 0, error: str | None = None):
        self.raw, self._offset, self._error = raw, offset, error

    def error(self):
        return self._error

    def value(self):
        return self.raw

    def key(self):
        return SECRET.encode()

    def topic(self):
        return "payguard.authorization"

    def partition(self):
        return 3

    def offset(self):
        return self._offset


def good(index: int) -> Message:
    request = {"authId": f"auth_{index}", "cardId": "card_1", "merchantId": "m1", "mcc": "5411",
               "amountMinor": 1000, "deviceId": "d1"}
    return Message(json.dumps({"request": request, "result": {"modelScore": 0.5},
                               "timestamp": "2026-12-17T03:00:00Z"}).encode(), offset=index)


def not_json(offset: int = 7) -> Message:
    return Message(f"{{not json {SECRET}".encode(), offset=offset)


class Kafka:
    """Fake consumer and producer that share one ordered log."""

    def __init__(self, batches=(), ack: str = "ok"):
        self.batches, self.ack = list(batches), ack
        self.log: list[str] = []
        self.sent: list[dict] = []
        self.configs: list[dict] = []
        self.pending = None

    # consumer side
    def subscribe(self, topics):
        pass

    def consume(self, num_messages, timeout):
        if not self.batches:
            raise KeyboardInterrupt
        return self.batches.pop(0)

    def commit(self, asynchronous):
        assert asynchronous is False
        self.log.append("commit")

    def close(self):
        self.log.append("close")

    # producer side
    def producer(self, config):
        self.configs.append(config)
        return self

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        if self.ack == "produce-raises":
            raise BufferError(f"queue full for {SECRET}")
        self.sent.append({"topic": topic, "value": value, "key": key, "headers": dict(headers)})
        self.log.append("produce")
        self.pending = on_delivery

    def flush(self, timeout):
        if self.ack == "timeout":
            return 1
        error = None if self.ack == "ok" else DeliveryError()
        self.log.append("acked" if error is None else "delivery-failed")
        self.pending(error, None)
        return 0


class DeliveryError:
    def name(self):
        return "UNKNOWN_TOPIC_OR_PART"


def install(module, monkeypatch, kafka: Kafka, observe) -> None:
    monkeypatch.setattr(module, "Consumer", lambda config: kafka)
    monkeypatch.setattr(dead_letter, "Producer", kafka.producer)
    store = type("Store", (), {"observe": lambda self, item: observe(item)})()
    if module is case_stream:
        monkeypatch.setattr(case_stream.CaseStore, "from_env", classmethod(lambda cls: store))
    else:
        monkeypatch.setattr(feature_stream.redis.Redis, "from_url", lambda url: None)
        monkeypatch.setattr(feature_stream, "FeatureStore", lambda client: store)


def storing(kafka: Kafka):
    return lambda item: kafka.log.append("observe")


@pytest.mark.parametrize("module", MODULES)
def test_bad_record_is_dead_lettered_and_acked_before_the_commit(module, monkeypatch) -> None:
    bad = not_json()
    kafka = Kafka([[good(0), bad, good(1)]])
    install(module, monkeypatch, kafka, storing(kafka))
    with pytest.raises(KeyboardInterrupt):
        module.main()

    assert kafka.log == ["observe", "produce", "acked", "observe", "commit", "close"]
    [record] = kafka.sent
    assert record["topic"] == "payguard.authorization.dlq"
    assert record["value"] == bad.raw, "raw bytes, unchanged"
    assert record["key"] == SECRET.encode()
    assert record["headers"] == {
        "dlq.original.topic": b"payguard.authorization",
        "dlq.original.partition": b"3",
        "dlq.original.offset": b"7",
        "dlq.error.class": b"JSONDecodeError",
        "dlq.consumer": module.__name__.rsplit(".", 1)[1].encode(),
    }
    assert kafka.configs[0]["acks"] == "all"
    assert kafka.configs[0]["enable.idempotence"] is True


@pytest.mark.parametrize("module", MODULES)
@pytest.mark.parametrize("raw", [
    b"", b"\xff\xfe", None, b"[]", b'"text"', b"null", b"{}",
    b'{"request": null, "result": {}, "timestamp": "2026-12-17T03:00:00Z"}',
    b'{"request": {"cardId": "c"}, "result": {}, "timestamp": "2026-12-17T03:00:00Z"}',
    b"[" * 100_000,
])
def test_parse_and_validation_failures_are_all_dead_lettered(module, raw, monkeypatch) -> None:
    kafka = Kafka([[Message(raw)]])
    install(module, monkeypatch, kafka, storing(kafka))
    with pytest.raises(KeyboardInterrupt):
        module.main()
    assert kafka.log == ["produce", "acked", "commit", "close"]
    assert kafka.sent[0]["value"] == raw


@pytest.mark.parametrize("module", MODULES)
@pytest.mark.parametrize("ack", ["delivery-error", "timeout", "produce-raises"])
def test_failed_dead_letter_write_halts_without_commit(module, ack, monkeypatch, capsys) -> None:
    kafka = Kafka([[good(0), not_json(), good(1)], [good(2)]], ack=ack)
    install(module, monkeypatch, kafka, storing(kafka))
    with pytest.raises(dead_letter.DeadLetterError) as halted:
        module.main()

    assert "commit" not in kafka.log
    assert kafka.log.count("observe") == 1, "nothing after the bad record is processed"
    assert kafka.log[-1] == "close"
    assert kafka.batches, "the next batch is never polled"
    error = capsys.readouterr().err
    assert "HALT" in error and "offset=7" in error
    printed = error + "".join(traceback.format_exception(halted.value))
    assert SECRET not in printed


@pytest.mark.parametrize("module", MODULES)
def test_success_log_names_the_position_and_not_the_payload(module, monkeypatch, capsys) -> None:
    payload = {"request": {"authId": "a", "cardId": SECRET, "amountMinor": SECRET},
               "result": [SECRET], "timestamp": SECRET}
    kafka = Kafka([[Message(json.dumps(payload).encode(), offset=9)]])
    install(module, monkeypatch, kafka, storing(kafka))
    with pytest.raises(KeyboardInterrupt):
        module.main()
    output = capsys.readouterr()
    assert "partition=3 offset=9" in output.err
    assert SECRET not in output.err + output.out


@pytest.mark.parametrize("module", MODULES)
def test_valid_events_never_touch_the_producer(module, monkeypatch) -> None:
    kafka = Kafka([[good(0), good(1)]])
    install(module, monkeypatch, kafka, storing(kafka))
    with pytest.raises(KeyboardInterrupt):
        module.main()
    assert kafka.log == ["observe", "observe", "commit", "close"]
    assert kafka.configs == [] and kafka.sent == []


@pytest.mark.parametrize("module", MODULES)
@pytest.mark.parametrize("failure", [RuntimeError, ValueError, KeyError])
def test_a_store_failure_is_not_dead_lettered(module, failure, monkeypatch) -> None:
    """Only parsing and validation route away; the store's own errors behave as before."""
    kafka = Kafka([[good(0)]])

    def observe(item):
        raise failure("store fault")

    install(module, monkeypatch, kafka, observe)
    with pytest.raises(failure):
        module.main()
    assert kafka.sent == [] and "commit" not in kafka.log


@pytest.mark.parametrize("module", MODULES)
def test_a_broker_error_message_still_raises(module, monkeypatch) -> None:
    kafka = Kafka([[Message(None, error="transport failure")]])
    install(module, monkeypatch, kafka, storing(kafka))
    with pytest.raises(RuntimeError, match="transport failure"):
        module.main()
    assert kafka.sent == [] and "commit" not in kafka.log


def test_a_retryable_conflict_still_retries_and_dead_letters_once(monkeypatch) -> None:
    class Deadlock(Exception):
        sqlstate = "40P01"

    kafka = Kafka()
    monkeypatch.setattr(dead_letter, "Producer", kafka.producer)
    stored, slept = [], []

    class Store:
        def observe(self, item):
            if not slept and item["request"]["authId"] == "auth_1":
                raise Deadlock("deadlock detected")
            stored.append(item["request"]["authId"])

    writer = dead_letter.DeadLetterWriter("unused:9092", "case_stream")
    attempt = case_stream.store_batch(Store(), [good(0), not_json(), good(1)],
                                      sleep=slept.append, dead_letters=writer)
    assert attempt == 2 and slept == [0.1]
    assert stored == ["auth_0", "auth_0", "auth_1"]
    assert len(kafka.sent) == 1 and writer.written == 1


def test_counters_are_served_as_prometheus_text(monkeypatch) -> None:
    kafka = Kafka()
    monkeypatch.setattr(dead_letter, "Producer", kafka.producer)
    writer = dead_letter.DeadLetterWriter("unused:9092", "case_stream")
    server = dead_letter.serve_metrics(writer, port=0, host="127.0.0.1")
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/metrics"

        def scrape() -> str:
            with urllib.request.urlopen(url, timeout=5) as response:
                return response.read().decode()

        label = '{consumer="case_stream"}'
        assert f"payguard_dead_letter_records_total{label} 0" in scrape()
        writer.write(not_json(), "JSONDecodeError")
        kafka.ack = "timeout"
        with pytest.raises(dead_letter.DeadLetterError):
            writer.write(not_json(8), "JSONDecodeError")
        text = scrape()
        assert f"payguard_dead_letter_records_total{label} 1" in text
        assert f"payguard_dead_letter_write_failures_total{label} 1" in text
    finally:
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("file", ["compose.yaml", "Makefile"])
def test_the_topic_is_declared_where_the_repository_declares_topics(file) -> None:
    text = (Path(__file__).parents[2] / file).read_text()
    assert re.search(rf"--topic {re.escape(dead_letter.TOPIC)}\s", text)
