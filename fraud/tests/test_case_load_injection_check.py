"""Unit tests for the load-plus-injection check's pure parts: no stack, no database, no Kafka.

The real workload (`case_load_check.Runner`) and the real induction
(`case_deadlock_check.run_injection`) are each already unit-tested in their own modules and
are exercised for real only by the scored run under
`docs/CASE_STORE_LOAD_INJECTION_PROTOCOL.md`. These tests pin what is new here: the L1-L3
scoring logic, the combined verdict rule (including the C8 exception and the inconclusive
rule), the injection loop's stopping logic with fakes standing in for the real induction, and
that the parser correctly extends `case_load_check`'s own parser rather than redeclaring it.
"""

from __future__ import annotations

from pathlib import Path

from payguard_fraud import case_deadlock_check as dlmod
from payguard_fraud import case_load_check as loadmod
from payguard_fraud import case_load_injection_check as check


def _l_facts(**overrides):
    base = {
        "l1_retry_logged": True, "l1_sqlstate": "40P01", "l1_log_line": "...",
        "l2_success_logged": True, "l2_first_attempt": 1, "l2_success_attempt": 2,
        "l3_pid_before": 45796, "l3_pid_after": 45796,
        "l3_alive_before": True, "l3_alive_after": True,
    }
    base.update(overrides)
    return base


def test_l1_l2_l3_all_hold_on_a_clean_absorbed_deadlock_under_load():
    checks = check.evaluate_injection_criteria(_l_facts())
    assert [c.name for c in checks] == ["L1", "L2", "L3"]
    assert all(c.ok for c in checks)


def test_l1_fails_without_a_retryable_sqlstate_even_if_a_retry_line_exists():
    l1 = next(c for c in check.evaluate_injection_criteria(_l_facts(l1_sqlstate="42703"))
              if c.name == "L1")
    assert not l1.ok


def test_l1_fails_if_no_retry_was_ever_logged():
    l1 = next(c for c in check.evaluate_injection_criteria(
        _l_facts(l1_retry_logged=False, l1_sqlstate=None)) if c.name == "L1")
    assert not l1.ok


def test_l2_fails_if_the_success_attempt_is_not_later_than_the_first():
    l2 = next(c for c in check.evaluate_injection_criteria(_l_facts(l2_success_attempt=1))
             if c.name == "L2")
    assert not l2.ok


def test_l3_fails_if_the_pid_changed_or_the_consumer_died():
    assert not next(c for c in check.evaluate_injection_criteria(
        _l_facts(l3_pid_after=999)) if c.name == "L3").ok
    assert not next(c for c in check.evaluate_injection_criteria(
        _l_facts(l3_alive_after=False)) if c.name == "L3").ok


def _passing_c_facts() -> dict:
    """The same shape test_case_load_check.passing_facts() uses, kept independent of that
    module so this file does not depend on another test file's internals."""
    return {
        "scored_expected": 18_100,
        "scored_requests": {"sent": 18_100, "ok": 18_100, "transport_failures": 0,
                            "http_errors": 0, "bad_status": 0},
        "distinct_auth_ids": 18_000,
        "threshold": 0.1,
        "expected_cases": 9_000,
        "outbox_rows": 18_000, "outbox_duplicate_auth_ids": 0,
        "outbox_unpublished": 0, "outbox_discarded": 0,
        "event_rows": 18_000, "events_not_sent": 0, "auth_ids_without_event": 0,
        "case_rows": 9_000, "cases_not_expected": 0, "expected_cases_missing": 0,
        "cases_without_event": 0, "duplicate_case_auth_ids": 0,
        "case_opened_rows": 9_000, "case_opened_duplicates": 0, "case_opened_without_case": 0,
        "idempotency_rows": 18_000, "distinct_keys": 18_000,
        "replays_sent": loadmod.REPLAYS, "replays_identical": loadmod.REPLAYS,
        "changed_body_sent": loadmod.CHANGED_BODY,
        "changed_body_rejected": loadmod.CHANGED_BODY,
        "twin_slots": 100, "twin_pairs": 100, "twin_pairs_identical": 100,
        "twin_extra_attempts": 0,
        "unbalanced_journals": 0, "journals_with_one_posting": 0,
        "authorization_rows": 7_000, "approved_first_time": 7_000,
        "attempt_rows": 18_000, "first_time_requests": 18_000,
        "case_deadlocks_delta": 0, "case_backends_before": 1, "case_backends_after": 1,
        "services_healthy_after": True, "service_health": {"api": True},
        "analyst_cycles": 120, "reviewed_cases": 120,
        "reviewed_cases_with_one_review": 120, "reviewed_cases_still_open": 0,
        "reviewed_cases_without_audit": 0,
        "review_races": loadmod.REVIEW_RACES, "review_races_one_winner": loadmod.REVIEW_RACES,
        "requests_used": 18_650, "cards_issued": 3_000, "cards_declared": 3_000,
        "rows_written": 160_000, "disk_minimum_gib": 10.2, "disk_tripped": False,
        "cpu_lock_held_throughout": True,
    }


def _passing_c_checks():
    facts = _passing_c_facts()
    return loadmod.evaluate_criteria(facts), loadmod.validity(facts)


def test_verdict_is_inconclusive_when_l1_was_never_achieved_regardless_of_everything_else():
    c_checks, valid = _passing_c_checks()
    l_checks = check.evaluate_injection_criteria(_l_facts())
    outcome, code = check.verdict(c_checks, l_checks, l1_achieved=False, valid=valid)
    assert (outcome, code) == ("inconclusive", 3)


def test_verdict_is_pass_when_l1_holds_and_c8_is_excluded_from_the_decision():
    c_checks, valid = _passing_c_checks()
    # C8 cannot hold by construction once a real deadlock was induced; force it to fail and
    # confirm the combined verdict is still a pass because C8 is excluded once L1 holds.
    c_checks = [c if c.name != "C8" else loadmod.Criterion(c.name, c.title, False, c.detail)
               for c in c_checks]
    l_checks = check.evaluate_injection_criteria(_l_facts())
    outcome, code = check.verdict(c_checks, l_checks, l1_achieved=True, valid=valid)
    assert (outcome, code) == ("pass", 0)


def test_verdict_is_fail_if_l1_holds_but_c3_does_not():
    c_checks, valid = _passing_c_checks()
    c_checks = [c if c.name != "C3" else loadmod.Criterion(c.name, c.title, False, c.detail)
               for c in c_checks]
    l_checks = check.evaluate_injection_criteria(_l_facts())
    outcome, code = check.verdict(c_checks, l_checks, l1_achieved=True, valid=valid)
    assert (outcome, code) == ("fail", 1)


def test_verdict_is_fail_if_l1_holds_but_l2_does_not():
    c_checks, valid = _passing_c_checks()
    l_checks = check.evaluate_injection_criteria(_l_facts(l2_success_attempt=1))
    outcome, code = check.verdict(c_checks, l_checks, l1_achieved=True, valid=valid)
    assert (outcome, code) == ("fail", 1)


def test_verdict_is_invalid_on_abort_even_if_l1_and_everything_else_holds():
    c_checks, valid = _passing_c_checks()
    l_checks = check.evaluate_injection_criteria(_l_facts())
    outcome, code = check.verdict(c_checks, l_checks, l1_achieved=True, valid=valid,
                                  aborted=True)
    assert (outcome, code) == ("invalid", 2)


def test_verdict_is_invalid_when_the_base_protocols_own_validity_floor_fails():
    c_checks, _ = _passing_c_checks()
    invalid = loadmod.Criterion("V1", "enough cases opened", False, {})
    l_checks = check.evaluate_injection_criteria(_l_facts())
    outcome, code = check.verdict(c_checks, l_checks, l1_achieved=True, valid=invalid)
    assert (outcome, code) == ("invalid", 2)


# -- injection_loop: stopping logic with a fake induction, not a real database --------------

def _fake_attempt(index: int, outcome: str) -> dlmod.AttemptRecord:
    return dlmod.AttemptRecord(index, f"auth_{index}", f"case_{index}", outcome)


def test_injection_loop_stops_as_soon_as_the_consumer_is_the_victim():
    outcomes = iter(["injector_victim", "sync_timeout", "consumer_victim", "consumer_victim"])
    calls = {"n": 0}

    def fake_inject(dsn, producer, nonce, index, log_path):
        calls["n"] += 1
        return _fake_attempt(index, next(outcomes))

    attempts, achieved, winning = check.injection_loop(
        "dsn", object(), "nonce", Path("/dev/null"), still_running=lambda: True,
        max_attempts=10, wallclock_budget=100.0, inject=fake_inject)
    assert calls["n"] == 3
    assert len(attempts) == 3
    assert achieved
    assert winning is not None and winning.outcome == "consumer_victim"


def test_injection_loop_stops_when_the_scored_window_ends_without_a_victim():
    states = iter([True, True, False])  # still_running() flips false after two attempts

    def fake_inject(dsn, producer, nonce, index, log_path):
        return _fake_attempt(index, "injector_victim")

    attempts, achieved, winning = check.injection_loop(
        "dsn", object(), "nonce", Path("/dev/null"), still_running=lambda: next(states),
        max_attempts=10, wallclock_budget=100.0, inject=fake_inject)
    assert len(attempts) == 2
    assert not achieved
    assert winning is None


def test_injection_loop_respects_the_max_attempts_cap():
    def fake_inject(dsn, producer, nonce, index, log_path):
        return _fake_attempt(index, "sync_timeout")

    attempts, achieved, winning = check.injection_loop(
        "dsn", object(), "nonce", Path("/dev/null"), still_running=lambda: True,
        max_attempts=3, wallclock_budget=100.0, inject=fake_inject)
    assert len(attempts) == 3
    assert not achieved


def test_injection_loop_respects_the_wallclock_budget():
    clock = {"t": 0.0}

    def fake_inject(dsn, producer, nonce, index, log_path):
        clock["t"] += 5.0  # each attempt "takes" 5 seconds of wallclock
        return _fake_attempt(index, "sync_timeout")

    attempts, achieved, winning = check.injection_loop(
        "dsn", object(), "nonce", Path("/dev/null"), still_running=lambda: True,
        max_attempts=100, wallclock_budget=12.0, inject=fake_inject, now=lambda: clock["t"])
    # Budget exhausted after the attempt that pushes the clock past 12s (attempts at t=0, 5, 10;
    # the loop checks the deadline before each attempt, so three attempts run (0 < 12, 5 < 12,
    # 10 < 12) and the fourth never starts because now() == 15 >= 12).
    assert len(attempts) == 3
    assert not achieved


def test_injection_loop_makes_zero_attempts_if_the_window_already_ended():
    def fake_inject(dsn, producer, nonce, index, log_path):  # pragma: no cover - never called
        raise AssertionError("must not be invoked when the window never ran")

    attempts, achieved, winning = check.injection_loop(
        "dsn", object(), "nonce", Path("/dev/null"), still_running=lambda: False,
        max_attempts=10, wallclock_budget=100.0, inject=fake_inject)
    assert attempts == []
    assert not achieved
    assert winning is None


# -- parser: extends case_load_check's own parser, does not redeclare it --------------------

def test_build_parser_extends_the_load_checks_own_parser():
    parser = check.build_parser()
    args = parser.parse_args(["--label", "shakedown"])
    # Settings inherited unchanged from case_load_check.build_parser().
    assert args.rate == loadmod.SCORED_RATE
    assert args.seconds == loadmod.SCORED_SECONDS
    assert args.cards == loadmod.CARDS
    # This checker's own additions, with its own evidence directory.
    assert args.out == Path("../bench/case_store_load_injection")
    assert args.injection_max_attempts == check.INJECTION_MAX_ATTEMPTS
    assert args.injection_wallclock_budget == check.INJECTION_WALLCLOCK_BUDGET_S
    assert args.consumer_pid is None
    assert args.consumer_log is None
    assert args.kafka_brokers == "127.0.0.1:19094"


def test_protocol_sha256_matches_the_frozen_file():
    import hashlib

    root = dlmod.ROOT
    digest = hashlib.sha256((root / check.PROTOCOL).read_bytes()).hexdigest()
    assert digest == check.PROTOCOL_SHA256
    for path, expected in check.REFERENCED_PROTOCOLS.items():
        assert hashlib.sha256((root / path).read_bytes()).hexdigest() == expected
