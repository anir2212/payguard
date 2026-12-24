"""Broker probe for the dead-letter check; runs inside payguard-score:local on the stack network.

Prints one JSON document per command. See docs/DLQ_BROKER_CHECK_PROTOCOL.md.
"""

from __future__ import annotations

import json
import sys
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource

BROKERS = "kafka:9092"
SOURCE = "payguard.authorization"
DLQ = "payguard.authorization.dlq"


def produce(key_hex: str, value_hex: str) -> dict:
    reports: list = []
    producer = Producer({"bootstrap.servers": BROKERS, "acks": "all"})
    producer.produce(SOURCE, key=bytes.fromhex(key_hex), value=bytes.fromhex(value_hex),
                     on_delivery=lambda error, message: reports.append((error, message)))
    producer.flush(30)
    error, message = reports[0]
    if error is not None:
        raise SystemExit(f"produce failed: {error.name()}")
    return {"partition": message.partition(), "offset": message.offset()}


def topics() -> dict:
    admin = AdminClient({"bootstrap.servers": BROKERS})
    metadata = admin.list_topics(timeout=10)
    info: dict = {"topics": sorted(metadata.topics)}
    if DLQ in metadata.topics:
        info["dlq_partitions"] = len(metadata.topics[DLQ].partitions)
        resource = ConfigResource(ConfigResource.Type.TOPIC, DLQ)
        config = admin.describe_configs([resource])[resource].result(timeout=10)
        info["dlq_retention_ms"] = config["retention.ms"].value
    return info


def read_dlq() -> dict:
    admin = AdminClient({"bootstrap.servers": BROKERS})
    metadata = admin.list_topics(timeout=10)
    if DLQ not in metadata.topics:
        return {"exists": False, "records": []}
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": f"dlq-probe-{uuid.uuid4()}",
                         "enable.auto.commit": False})
    records = []
    for partition in metadata.topics[DLQ].partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(DLQ, partition), timeout=10)
        if high <= low:
            continue
        consumer.assign([TopicPartition(DLQ, partition, low)])
        while True:
            message = consumer.poll(10)
            if message is None:
                raise SystemExit("timed out reading the dead-letter topic")
            if message.error():
                raise SystemExit(f"read failed: {message.error()}")
            records.append({
                "partition": message.partition(), "offset": message.offset(),
                "key_hex": (message.key() or b"").hex(), "value_hex": message.value().hex(),
                "headers": {name: value.decode() for name, value in (message.headers() or [])},
            })
            if message.offset() >= high - 1:
                break
    consumer.close()
    return {"exists": True, "records": records}


def committed(partition: str) -> dict:
    result = {}
    for group in ("payguard-features-v1", "payguard-cases-v1"):
        consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": group,
                             "enable.auto.commit": False})
        offsets = consumer.committed([TopicPartition(SOURCE, int(partition))], timeout=10)
        result[group] = offsets[0].offset  # Negative when the group has committed nothing.
        consumer.close()
    return result


def delete_dlq() -> dict:
    admin = AdminClient({"bootstrap.servers": BROKERS})
    admin.delete_topics([DLQ])[DLQ].result(timeout=30)
    return {"deleted": DLQ}


COMMANDS = {"produce": produce, "topics": topics, "read-dlq": read_dlq,
            "committed": committed, "delete-dlq": delete_dlq}

if __name__ == "__main__":
    print(json.dumps(COMMANDS[sys.argv[1]](*sys.argv[2:])))
