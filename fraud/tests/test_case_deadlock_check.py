"""Unit tests for the injected-deadlock check's pure parts: no stack, no database, no Kafka.

The real induction (`run_injection`) needs a genuine PostgreSQL deadlock and is exercised
only by the scored run under `docs/CASE_STORE_DEADLOCK_INJECTION_PROTOCOL.md`, never here.
These tests pin the parts that can be tested with fakes: message shape, log parsing,
attempt bookkeeping, the I1-I5 scoring logic, and the overwrite-refusing evidence path.
"""

from __future__ import annotations

import pytest

from payguard_fraud import case_deadlock_check as check


def test_auth_and_case_ids_are_deterministic_and_namespaced():
    first = check.auth_id_for("abc123", 7)
    assert first == check.auth_id_for("abc123", 7)
    assert first.startswith("auth_dlk_abc123_")
    assert check.case_id_for(first) == f"case_{first}"


def test_build_message_opens_a_case_above_threshold():
    message = check.build_message(check.auth_id_for("nonce", 0))
    assert message["result"]["modelScore"] >= check.THRESHOLD
    assert message["request"]["authId"] == check.auth_id_for("nonce", 0)


def test_evidence_path_refuses_to_overwrite(tmp_path):
    target = check.evidence_path(tmp_path, "first", "2026-12-11")
    target.write_text("{}")
    with pytest.raises(FileExistsError):
        check.evidence_path(tmp_path, "first", "2026-12-11")


def test_evidence_path_rejects_bad_labels(tmp_path):
    with pytest.raises(ValueError):
        check.evidence_path(tmp_path, "", "2026-12-11")
    with pytest.raises(ValueError):
        check.evidence_path(tmp_path, "a/b", "2026-12-11")
    with pytest.raises(ValueError):
        check.evidence_path(tmp_path, " a", "2026-12-11")


def test_sqlstate_mapping_is_pscyopgs_own_fixed_table():
    """Not an inference from log text: the driver's own error table, read directly.

    Reads psycopg's mapping, so it is skipped where the driver is absent. Public CI
    installs no database driver, and a missing optional dependency is not a defect in
    this check; every other test here runs without it.
    """
    pytest.importorskip("psycopg", reason="needs the psycopg driver to read its SQLSTATE table")
    assert check.sqlstate_of_deadlock_detected() == "40P01"
    assert check.sqlstate_of_serialization_failure() == "40001"


def test_parse_consumer_log_extracts_retry_and_success_across_embedded_newlines():
    # A real psycopg DeadlockDetected message embeds its own DETAIL/HINT newlines, so the
    # retry line case_stream.py prints spans several physical lines in the captured file.
    log = (
        "case_stream: retrying batch after attempt 1/5 hit a retryable conflict "
        "(DeadlockDetected: deadlock detected\n"
        "DETAIL:  Process 123 waits for ShareLock on transaction 456; blocked by process 124.\n"
        "HINT:  See server log for query details.)\n"
        "case_stream: batch succeeded on attempt 2/5 after a retryable conflict (messages=1)\n"
    )
    parsed = check.parse_consumer_log(log)
    assert len(parsed["retries"]) == 1
    retry = parsed["retries"][0]
    assert retry["attempt"] == 1 and retry["of"] == 5
    assert retry["exception_class"] == "DeadlockDetected"
    assert "ShareLock" in retry["message"]
    assert len(parsed["successes"]) == 1
    assert parsed["successes"][0] == {"attempt": 2, "of": 5,
                                      "line": "case_stream: batch succeeded on attempt 2/5 "
                                             "after a retryable conflict"}


def test_parse_consumer_log_is_empty_for_an_empty_log():
    parsed = check.parse_consumer_log("")
    assert parsed == {"retries": [], "successes": []}


def test_parse_consumer_log_ignores_unrelated_lines():
    parsed = check.parse_consumer_log("some unrelated line\nanother one\n")
    assert parsed == {"retries": [], "successes": []}


def test_summarize_attempts_counts_every_outcome():
    attempts = [
        check.AttemptRecord(0, "a0", "c0", "injector_victim"),
        check.AttemptRecord(1, "a1", "c1", "sync_timeout"),
        check.AttemptRecord(2, "a2", "c2", "consumer_victim"),
    ]
    assert check.summarize_attempts(attempts) == {
        "total": 3, "consumer_victim": 1, "injector_victim": 1, "sync_timeout": 1, "error": 0}


def test_wait_until_returns_true_as_soon_as_check_passes():
    clock = {"t": 0.0}
    calls = {"n": 0}

    def check_fn():
        calls["n"] += 1
        return calls["n"] >= 3

    sleeps = []
    assert check.wait_until(check_fn, timeout=10, poll=0.1, sleep=sleeps.append,
                            now=lambda: clock["t"])
    assert calls["n"] == 3
    assert sleeps == [0.1, 0.1]


def test_wait_until_times_out_without_the_condition_firing():
    clock = {"t": 0.0}

    def advancing_sleep(seconds):
        clock["t"] += seconds

    assert not check.wait_until(lambda: False, timeout=1.0, poll=0.3,
                                sleep=advancing_sleep, now=lambda: clock["t"])


def _facts(**overrides):
    base = {
        "i1_retry_logged": True, "i1_sqlstate": "40P01", "i1_log_line": "...",
        "i2_success_logged": True, "i2_first_attempt": 1, "i2_success_attempt": 2,
        "i3_sent": 3, "i3_missing": 0, "i3_orphaned": 0, "i3_duplicated": 0,
        "i4_pid_before": 123, "i4_pid_after": 123, "i4_alive_before": True, "i4_alive_after": True,
        "i5_injector_sessions_open": 0, "i5_disk_free_gib_start": 10.0,
        "i5_disk_free_gib_end": 9.9, "i5_disk_tripped": False,
    }
    base.update(overrides)
    return base


def test_all_criteria_hold_on_a_clean_absorbed_deadlock():
    checks = check.evaluate_criteria(_facts())
    assert all(c.ok for c in checks)
    outcome, code = check.verdict(True, checks)
    assert (outcome, code) == ("pass", 0)


def test_i1_fails_without_a_retryable_sqlstate_even_if_a_retry_line_exists():
    checks = check.evaluate_criteria(_facts(i1_sqlstate="42703"))
    i1 = next(c for c in checks if c.name == "I1")
    assert not i1.ok


def test_i2_fails_if_the_success_attempt_is_not_later_than_the_first():
    checks = check.evaluate_criteria(_facts(i2_success_attempt=1))
    i2 = next(c for c in checks if c.name == "I2")
    assert not i2.ok


def test_i3_fails_on_any_missing_orphaned_or_duplicated_row():
    def i3(**overrides):
        return next(c for c in check.evaluate_criteria(_facts(**overrides)) if c.name == "I3")

    assert not i3(i3_missing=1).ok
    assert not i3(i3_orphaned=1).ok
    assert not i3(i3_duplicated=1).ok


def test_i4_fails_if_the_pid_changed_or_the_consumer_died():
    assert not next(c for c in check.evaluate_criteria(_facts(i4_pid_after=999))
                    if c.name == "I4").ok
    assert not next(c for c in check.evaluate_criteria(_facts(i4_alive_after=False))
                    if c.name == "I4").ok


def test_i5_fails_on_a_stray_session_or_a_tripped_disk_floor():
    assert not next(c for c in check.evaluate_criteria(_facts(i5_injector_sessions_open=1))
                    if c.name == "I5").ok
    assert not next(c for c in check.evaluate_criteria(_facts(i5_disk_tripped=True))
                    if c.name == "I5").ok


def test_verdict_is_inconclusive_when_i1_was_never_achieved_regardless_of_other_facts():
    # Even facts that would otherwise all pass must not count as a pass without I1.
    checks = check.evaluate_criteria(_facts())
    outcome, code = check.verdict(False, checks)
    assert (outcome, code) == ("inconclusive", 3)


def test_verdict_is_fail_if_i1_holds_but_another_criterion_does_not():
    checks = check.evaluate_criteria(_facts(i3_missing=1))
    outcome, code = check.verdict(True, checks)
    assert (outcome, code) == ("fail", 1)


def test_alive_is_false_for_a_pid_that_does_not_exist():
    import os

    assert check.alive(os.getpid()), "this very process is alive"
    assert not check.alive(99_999_999)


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
    assert check.git_dirty_paths(tmp_path) == []
    (tmp_path / "f.txt").write_text("y")
    assert check.git_dirty_paths(tmp_path) != []


def test_git_commit_falls_back_to_unknown_outside_any_repo(tmp_path):
    assert check.git_commit(tmp_path) == "unknown"


def test_injected_payload_is_parsable_by_every_consumer_of_the_topic() -> None:
    """The injected message must satisfy ScoreRequest, not only CaseStore.observe.

    Regression guard. The first version of this payload omitted `mcc`, the one
    ScoreRequest field with no default. feature_stream validates every message on
    payguard.authorization against it, raised a ValidationError that nothing caught,
    and died permanently: offsets commit only after a whole batch, so the poison
    message's offset was never committed and any restart re-crashed on it.
    """
    from payguard_fraud.case_deadlock_check import build_message
    from payguard_fraud.score_api import ScoreRequest

    payload = build_message("auth_probe", 0.9)
    request = ScoreRequest.model_validate(payload["request"] | {"timestamp": payload["timestamp"]})
    assert request.auth_id == "auth_probe"
    assert request.mcc
