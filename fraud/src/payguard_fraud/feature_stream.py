"""At-least-once Kafka consumer that updates Redis once per auth event ID."""

from __future__ import annotations

import json
import os

import redis
from confluent_kafka import Consumer

from payguard_fraud.dead_letter import (
    DeadLetterWriter,
    parse_or_dead_letter,
    start_metrics_from_env,
    store_or_dead_letter,
)
from payguard_fraud.score_api import FeatureStore, ScoreRequest, to_event

BATCH = 500


def parse_request(value: bytes) -> ScoreRequest:
    payload = json.loads(value)
    return ScoreRequest.model_validate(payload["request"] | {"timestamp": payload["timestamp"]})


def is_record_rejection(exc: BaseException) -> bool:
    """True when Redis's client cannot encode the record's text (a lone surrogate)."""
    return isinstance(exc, UnicodeEncodeError)


def main() -> None:
    broker = os.getenv("PAYGUARD_KAFKA_BROKERS", "127.0.0.1:19092")
    client = redis.Redis.from_url(os.getenv("PAYGUARD_REDIS_URL", "redis://127.0.0.1:16379/0"))
    store = FeatureStore(client)
    dead_letters = DeadLetterWriter(broker, "feature_stream")
    start_metrics_from_env(dead_letters)
    consumer = Consumer({
        "bootstrap.servers": broker,
        "group.id": "payguard-features-v1",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["payguard.authorization"])
    try:
        while True:
            # One synchronous commit per batch, after every event in it is applied
            # or, if malformed, acknowledged by the dead-letter topic.
            # A crash mid-batch replays the batch; observe() skips seen event IDs.
            messages = consumer.consume(num_messages=BATCH, timeout=1.0)
            for message in messages:
                if message.error():
                    raise RuntimeError(str(message.error()))
                request = parse_or_dead_letter(message, parse_request, dead_letters)
                if request is not None:
                    store_or_dead_letter(message, store.observe, to_event(request),
                                         dead_letters, is_record_rejection)
            if messages:
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
