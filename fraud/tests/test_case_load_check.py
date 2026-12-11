"""Unit tests for the case-store load check's pure parts: no stack, no database."""

from __future__ import annotations

import json

import pytest

from payguard_fraud import case_load_check as check

CARDS = [f"card_{index:04d}" for index in range(50)]


def test_request_is_deterministic_and_tagged():
    first = check.mixed_request("run1", CARDS, 7)
    again = check.mixed_request("run1", CARDS, 7)
    assert first == again
    assert first["authId"] == "auth_cl_run1_7"
    assert first["idempotencyKey"] == "clauth_run1_7"
    assert first["cardId"] in CARDS
    assert first["currency"] == "SGD"


def test_warm_up_tag_cannot_collide_with_the_scored_window():
    scored = check.mixed_request("run1", CARDS, 7)
    warm = check.mixed_request("run1", CARDS, 7, check.WARMUP_TAG)
    assert scored["authId"] != warm["authId"]
    assert scored["idempotencyKey"] != warm["idempotencyKey"]
    assert warm["authId"].startswith("auth_wu_run1_")


def test_burst_blocks_are_small_amounts_from_a_new_device():
    burst = check.mixed_request("run1", CARDS, 3)
    normal = check.mixed_request("run1", CARDS, 300)
    assert burst["amountMinor"] < 200
    assert burst["deviceId"].startswith("cl_new_device_")
    assert normal["amountMinor"] in check.AMOUNTS
    assert normal["deviceId"].startswith("cl_device_")


def test_every_request_body_is_within_the_api_contract():
    for index in range(0, 500, 7):
        body = check.mixed_request("run1", CARDS, index)
        assert body["authId"].startswith("auth_")
        assert body["mcc"] in check.MCCS
        assert body["country"] in check.COUNTRIES
        assert 0.0 <= body["merchantRisk"] <= 1.0
        assert 0.0 <= body["priorRefundRatio"] <= 1.0
        assert body["amountMinor"] > 0
        assert 8 <= len(body["idempotencyKey"]) <= 128


def test_twin_slots_and_their_count():
    assert check.is_twin(0)
    assert check.is_twin(check.TWIN_EVERY)
    assert not check.is_twin(1)
    assert check.scored_request_count(100, 180) == 18_100
    # Index 0 is a twin slot, so a 10-second window at 100/s has six of them.
    assert check.scored_request_count(100, 10) == 1_006
    assert check.scored_request_count(10, 2, every=5) == 24
    assert check.scored_request_count(0, 10) == 0
    assert sum(check.is_twin(i) for i in range(1_000)) == 6
    assert sum(check.is_twin(i) for i in range(18_000)) == 100


def test_departure_times_are_evenly_paced():
    times = check.departure_times(100.0, 50.0, 5)
    assert times == [100.0, 100.02, 100.04, 100.06, 100.08]
    with pytest.raises(ValueError):
        check.departure_times(0.0, 0.0, 1)


def test_budget_is_a_hard_cap():
    budget = check.Budget(3)
    assert budget.take()
    assert budget.take(2)
    assert not budget.take()
    assert budget.used == 3
    assert budget.refused == 1


def test_disk_guard_trips_at_the_floor_and_keeps_the_minimum():
    readings = iter([20.0, 12.0, 8.5])
    guard = check.DiskGuard(8.5, lambda: next(readings))
    assert guard.start_gib == 20.0
    guard.sample()
    assert not guard.tripped
    assert guard.minimum_gib == 12.0
    guard.sample()
    assert guard.tripped
    assert guard.minimum_gib == 8.5


def test_percentile_and_pid_parsing():
    assert check.percentile([], 0.5) == 0.0
    assert check.percentile([5.0, 1.0, 3.0], 0.0) == 1.0
    assert check.percentile([5.0, 1.0, 3.0], 1.0) == 5.0
    assert check.parse_pids("outbox:12,cases:34") == {"outbox": 12, "cases": 34}
    assert check.parse_pids("") == {}
    with pytest.raises(ValueError):
        check.parse_pids("outbox")


def test_evidence_is_never_overwritten(tmp_path):
    target = check.evidence_path(tmp_path, "first", "2026-12-11")
    assert target.name == "first_2026-12-11.json"
    target.write_text("{}")
    with pytest.raises(FileExistsError):
        check.evidence_path(tmp_path, "first", "2026-12-11")
    with pytest.raises(ValueError):
        check.evidence_path(tmp_path, "bad/label", "2026-12-11")


def passing_facts() -> dict:
    """Facts a clean run would produce, with the declared counts."""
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
        "replays_sent": check.REPLAYS, "replays_identical": check.REPLAYS,
        "changed_body_sent": check.CHANGED_BODY, "changed_body_rejected": check.CHANGED_BODY,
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
        "review_races": check.REVIEW_RACES, "review_races_one_winner": check.REVIEW_RACES,
        "requests_used": 18_650, "cards_issued": 3_000, "cards_declared": 3_000,
        "rows_written": 160_000, "disk_minimum_gib": 10.2, "disk_tripped": False,
        "cpu_lock_held_throughout": True,
    }


def test_a_clean_run_passes_every_criterion():
    checks = check.evaluate_criteria(passing_facts())
    assert [c.name for c in checks] == ["C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9",
                                        "C10"]
    assert all(c.ok for c in checks)
    valid = check.validity(passing_facts())
    assert valid.ok
    assert check.verdict(checks, valid) == ("pass", 0)


@pytest.mark.parametrize(("name", "change"), [
    ("C1", {"scored_requests": {"sent": 18_099, "ok": 18_099, "transport_failures": 1,
                                "http_errors": 0, "bad_status": 0}}),
    ("C2", {"outbox_unpublished": 1}),
    ("C2", {"outbox_duplicate_auth_ids": 2}),
    ("C3", {"event_rows": 17_999}),
    ("C3", {"events_not_sent": 1}),
    ("C4", {"cases_not_expected": 1}),
    ("C4", {"expected_cases": 8_999}),
    ("C4", {"expected_cases_missing": 1}),
    ("C4", {"duplicate_case_auth_ids": 1}),
    ("C5", {"case_opened_duplicates": 1}),
    ("C6", {"replays_identical": 199}),
    ("C6", {"changed_body_rejected": 49}),
    ("C6", {"twin_pairs_identical": 99}),
    ("C6", {"twin_extra_attempts": 1}),
    ("C7", {"unbalanced_journals": 1}),
    ("C7", {"attempt_rows": 18_001}),
    ("C8", {"case_deadlocks_delta": 1}),
    ("C8", {"case_backends_after": 40}),
    ("C8", {"services_healthy_after": False}),
    ("C9", {"analyst_cycles": 39}),
    ("C9", {"reviewed_cases_with_one_review": 119}),
    ("C9", {"review_races_one_winner": 9}),
    ("C10", {"disk_tripped": True}),
    ("C10", {"cpu_lock_held_throughout": False}),
    ("C10", {"rows_written": check.ROW_BUDGET + 1}),
])
def test_each_criterion_fails_on_its_own_breach(name, change):
    facts = passing_facts() | change
    checks = check.evaluate_criteria(facts)
    failed = [c.name for c in checks if not c.ok]
    assert failed == [name], f"expected only {name} to fail, got {failed}"
    assert check.verdict(checks, check.validity(facts)) == ("fail", 1)


def test_too_few_cases_or_missing_cards_make_a_run_invalid_not_failed():
    facts = passing_facts() | {"case_rows": 10, "expected_cases": 10, "case_opened_rows": 10}
    checks = check.evaluate_criteria(facts)
    valid = check.validity(facts)
    assert not valid.ok
    assert check.verdict(checks, valid) == ("invalid", 2)
    short = passing_facts() | {"cards_issued": 2_999}
    assert not check.validity(short).ok


def test_an_abort_is_invalid_even_when_every_criterion_holds():
    facts = passing_facts()
    checks = check.evaluate_criteria(facts)
    assert check.verdict(checks, check.validity(facts), aborted=True) == ("invalid", 2)


def test_reply_payload_parses_json():
    reply = check.Reply(200, json.dumps({"status": "APPROVED"}), None, 0.01)
    assert reply.payload["status"] == "APPROVED"
    assert check.Reply(0, "", "boom", 0.0).payload == {}


def test_git_commit_reads_head_of_a_real_repo(tmp_path):
    import subprocess

    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=tmp_path, check=True)
    subprocess.run(["git", "config", "user.name", "t"], cwd=tmp_path, check=True)
    (tmp_path / "f.txt").write_text("x")
    subprocess.run(["git", "add", "f.txt"], cwd=tmp_path, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "x"], cwd=tmp_path, check=True)
    commit = check.git_commit(tmp_path)
    assert len(commit) == 40


def test_git_commit_falls_back_to_unknown_outside_any_repo(tmp_path):
    assert check.git_commit(tmp_path) == "unknown"
