"""A retryable database conflict must not kill the case consumer.

Regression test for the 11 December 2026 failed case-store load run
(`bench/case_store_load/first_2026-12-11.json`). That run recorded one
PostgreSQL deadlock, an unhealthy cases worker, and 285 of 18,000 authorization
events never written to the case store. `case_stream.main` stored each message
with no exception handling, so a single deadlock -- a normal, retryable
condition under concurrency -- propagated out of `main` and ended the process.
Nothing restarted it, so every later event went unconsumed.

These tests pin the fix: a retryable conflict is retried and the batch is still
committed exactly once, while a non-retryable error still leaves its batch
uncommitted.
"""

from __future__ import annotations

import json

import pytest

from payguard_fraud import case_stream


class Message:
    def __init__(self, payload: dict):
        self.payload = payload

    def error(self):
        return None

    def value(self) -> bytes:
        return json.dumps(self.payload).encode()


class Deadlock(Exception):
    """Stands in for psycopg's DeadlockDetected, which carries SQLSTATE 40P01."""

    sqlstate = "40P01"


class SerializationFailure(Exception):
    sqlstate = "40001"


class Undefined(Exception):
    """A real bug, not a conflict: SQLSTATE 42703 undefined_column."""

    sqlstate = "42703"


def event(index: int) -> dict:
    request = {"authId": f"auth_{index}", "cardId": "card_1", "merchantId": "m1",
               "mcc": "5411", "amountMinor": 1000, "deviceId": "d1"}
    return {"request": request, "result": {"modelScore": 0.9},
            "timestamp": "2026-12-11T03:00:00Z"}


def test_a_deadlock_is_retryable_and_a_real_bug_is_not() -> None:
    assert case_stream.is_retryable(Deadlock("deadlock detected"))
    assert case_stream.is_retryable(SerializationFailure("could not serialize"))
    assert case_stream.is_retryable(Exception("database is locked"))
    assert not case_stream.is_retryable(Undefined('column "nope" does not exist'))
    assert not case_stream.is_retryable(RuntimeError("broker transport failure"))


def test_one_deadlock_is_retried_and_every_message_is_stored(monkeypatch) -> None:
    monkeypatch.setenv("PAYGUARD_CASE_STREAM_ATTEMPTS", "5")
    stored: list[str] = []
    calls = {"n": 0}

    class Store:
        def observe(self, item: dict) -> None:
            calls["n"] += 1
            # Fail once, part-way through the batch, exactly as a deadlock would.
            if calls["n"] == 2:
                raise Deadlock("deadlock detected")
            stored.append(item["request"]["authId"])

    slept: list[float] = []
    messages = [Message(event(i)) for i in range(3)]
    attempt = case_stream.store_batch(Store(), messages, sleep=slept.append)

    assert attempt == 2, "the second attempt should succeed"
    assert slept == [0.1], "one backoff between the two attempts"
    # auth_0 is stored twice because the retry replays the whole batch. That is
    # safe only because observe() is idempotent per authorization id.
    assert stored == ["auth_0", "auth_0", "auth_1", "auth_2"]
    assert set(stored) == {"auth_0", "auth_1", "auth_2"}, "no event is dropped"


def test_a_persistent_deadlock_exhausts_the_budget_and_never_commits(monkeypatch) -> None:
    monkeypatch.setenv("PAYGUARD_CASE_STREAM_ATTEMPTS", "3")

    class Store:
        def observe(self, item: dict) -> None:
            raise Deadlock("deadlock detected")

    slept: list[float] = []
    with pytest.raises(Deadlock):
        case_stream.store_batch(Store(), [Message(event(0))], sleep=slept.append)
    assert slept == [0.1, 0.2], "bounded, increasing backoff, then give up"


def test_a_non_retryable_error_is_raised_immediately(monkeypatch) -> None:
    monkeypatch.setenv("PAYGUARD_CASE_STREAM_ATTEMPTS", "5")

    class Store:
        def observe(self, item: dict) -> None:
            raise Undefined('column "nope" does not exist')

    slept: list[float] = []
    with pytest.raises(Undefined):
        case_stream.store_batch(Store(), [Message(event(0))], sleep=slept.append)
    assert slept == [], "a real bug must not be retried"


def test_the_whole_batch_is_stored_before_the_commit(monkeypatch) -> None:
    """The ordering the original run depended on, kept intact by the fix."""
    monkeypatch.setenv("PAYGUARD_CASE_STREAM_ATTEMPTS", "5")
    log: list[str] = []

    class Store:
        def observe(self, item: dict) -> None:
            log.append(f"store:{item['request']['authId']}")

    class FakeConsumer:
        def __init__(self, batches: list[list[Message]]):
            self.batches = list(batches)

        def subscribe(self, topics: list[str]) -> None:
            pass

        def consume(self, num_messages: int, timeout: float) -> list[Message]:
            if not self.batches:
                raise KeyboardInterrupt
            return self.batches.pop(0)

        def commit(self, asynchronous: bool) -> None:
            assert asynchronous is False
            log.append("commit")

        def close(self) -> None:
            log.append("close")

    batches = [[Message(event(0)), Message(event(1))]]
    monkeypatch.setattr(case_stream, "Consumer", lambda config: FakeConsumer(batches))
    monkeypatch.setattr(case_stream.CaseStore, "from_env", classmethod(lambda cls: Store()))
    with pytest.raises(KeyboardInterrupt):
        case_stream.main()

    assert log == ["store:auth_0", "store:auth_1", "commit", "close"]


def test_an_empty_poll_commits_nothing(monkeypatch) -> None:
    """An idle consumer must not advance offsets it has not stored."""
    log: list[str] = []

    class Store:
        def observe(self, item: dict) -> None:
            log.append("store")

    class FakeConsumer:
        def __init__(self):
            self.polls = 0

        def subscribe(self, topics: list[str]) -> None:
            pass

        def consume(self, num_messages: int, timeout: float) -> list[Message]:
            self.polls += 1
            if self.polls > 2:
                raise KeyboardInterrupt
            return []

        def commit(self, asynchronous: bool) -> None:
            log.append("commit")

        def close(self) -> None:
            log.append("close")

    monkeypatch.setattr(case_stream, "Consumer", lambda config: FakeConsumer())
    monkeypatch.setattr(case_stream.CaseStore, "from_env", classmethod(lambda cls: Store()))
    with pytest.raises(KeyboardInterrupt):
        case_stream.main()

    assert log == ["close"], "no store and no commit on empty polls"
