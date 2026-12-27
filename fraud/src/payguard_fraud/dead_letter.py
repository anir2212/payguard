"""Route a record that can never be processed to a dead-letter topic, or halt.

Parse and validation failures come here, and so do store rejections that the record
itself causes, as each consumer's ``rejected`` test decides (text that cannot be
encoded, or a value the database refuses). Other store and broker errors are not the
record's fault and are left to the caller. The caller commits its offsets after
``write`` returns, which happens only once the broker has acknowledged the record.
If it cannot be written, ``DeadLetterError`` stops the consumer with the offset
uncommitted, so nothing is dropped.

Logs and error messages carry the record's position and error class only. Exception
text is never included: a validation error quotes the payload.
"""

from __future__ import annotations

import os
import sys
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from confluent_kafka import Producer

TOPIC = "payguard.authorization.dlq"
# What parsing raises for bytes or a shape it cannot use. JSONDecodeError,
# UnicodeDecodeError and pydantic's ValidationError are all ValueErrors.
MALFORMED = (ValueError, KeyError, TypeError, RecursionError)
DELIVERY_TIMEOUT_MS = 10_000
FLUSH_TIMEOUT_S = 15.0


class DeadLetterError(RuntimeError):
    """A malformed record could not be written to the dead-letter topic."""


class DeadLetterWriter:
    def __init__(self, brokers: str, consumer: str):
        self.brokers, self.consumer = brokers, consumer
        self.written = 0
        self.failures = 0
        self._producer = None  # Created on the first malformed record.

    def write(self, message: Any, error_class: str) -> None:
        """Return only after the broker acknowledges the copy of ``message``."""
        position = (f"topic={message.topic()} partition={message.partition()} "
                    f"offset={message.offset()} error={error_class}")
        failure = self._send(message, error_class)
        if failure:
            self.failures += 1
            text = (f"{self.consumer}: HALT: dead-letter write to {TOPIC} failed ({failure}) "
                    f"for {position}; offset not committed")
            print(text, file=sys.stderr, flush=True)
            raise DeadLetterError(text)
        self.written += 1
        print(f"{self.consumer}: dead-lettered record to {TOPIC} {position}",
              file=sys.stderr, flush=True)

    def _send(self, message: Any, error_class: str) -> str | None:
        """The reason the write failed, or None once it is acknowledged."""
        reports: list = []
        try:
            if self._producer is None:
                self._producer = Producer({
                    "bootstrap.servers": self.brokers,
                    "acks": "all",
                    "enable.idempotence": True,
                    "message.timeout.ms": DELIVERY_TIMEOUT_MS,
                })
            headers = {
                "dlq.original.topic": message.topic(),
                "dlq.original.partition": str(message.partition()),
                "dlq.original.offset": str(message.offset()),
                "dlq.error.class": error_class,
                "dlq.consumer": self.consumer,
            }
            self._producer.produce(
                TOPIC, value=message.value(), key=message.key(),
                headers=[(name, text.encode()) for name, text in headers.items()],
                on_delivery=lambda error, _: reports.append(error))
            self._producer.flush(FLUSH_TIMEOUT_S)
        except Exception as exc:
            return exc.__class__.__name__
        if not reports:
            return "no acknowledgement before the flush timeout"
        return None if reports[0] is None else reports[0].name()

    def render(self) -> str:
        label = f'{{consumer="{self.consumer}"}}'
        return "\n".join([
            "# HELP payguard_dead_letter_records_total Malformed records acknowledged by the "
            "dead-letter topic",
            "# TYPE payguard_dead_letter_records_total counter",
            f"payguard_dead_letter_records_total{label} {self.written}",
            "# HELP payguard_dead_letter_write_failures_total Dead-letter writes that halted "
            "the consumer",
            "# TYPE payguard_dead_letter_write_failures_total counter",
            f"payguard_dead_letter_write_failures_total{label} {self.failures}",
        ]) + "\n"


def parse_or_dead_letter[T](message: Any, parse: Callable[[bytes], T],
                            writer: DeadLetterWriter) -> T | None:
    """The parsed record, or None once the malformed record is safely dead-lettered."""
    try:
        return parse(message.value())
    except MALFORMED as exc:
        error_class = exc.__class__.__name__
    # Outside the except block, so a halt's traceback does not chain the parse
    # error and print the payload.
    writer.write(message, error_class)
    return None


def store_or_dead_letter[T](message: Any, store: Callable[[T], object], item: T,
                           writer: DeadLetterWriter,
                           rejected: Callable[[BaseException], bool]) -> bool:
    """True once ``store(item)`` succeeds, False once the record it rejected is dead-lettered.

    ``rejected`` must be True only for errors the record's own content causes, which
    retrying can never fix. Every other error propagates, so the batch is not committed.
    """
    try:
        store(item)
        return True
    except BaseException as exc:
        if not rejected(exc):
            raise
        error_class = exc.__class__.__name__
    # Outside the except block, as in parse_or_dead_letter: a store error can quote
    # the rejected value.
    writer.write(message, error_class)
    return False


def serve_metrics(writer: DeadLetterWriter, port: int,
                  host: str = "0.0.0.0") -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            body = writer.render().encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer((host, port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def start_metrics_from_env(writer: DeadLetterWriter) -> None:
    """Serve the counters when PAYGUARD_CONSUMER_METRICS_PORT is set."""
    port = os.getenv("PAYGUARD_CONSUMER_METRICS_PORT")
    if port:
        serve_metrics(writer, int(port))
