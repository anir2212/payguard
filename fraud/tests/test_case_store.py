"""Case ingestion is idempotent; drafts and reviews are role-checked and audited."""

from __future__ import annotations

import pytest

from payguard_fraud.case_agent import build_graph
from payguard_fraud.case_store import (
    EARLIEST_SORTABLE,
    LATEST_SORTABLE,
    Actor,
    CaseStore,
    _sortable,
)

LEAD = Actor("lead_1", "lead")


@pytest.mark.parametrize(("stamp", "clamped"), [
    ("0001-01-01T00:00:00+14:00", EARLIEST_SORTABLE),
    ("9999-12-31T23:59:59-12:00", LATEST_SORTABLE),
])
def test_timestamp_normalization_does_not_crash_on_utc_overflow(stamp: str, clamped: str,
                                                                 tmp_path) -> None:
    assert _sortable(stamp) == clamped
    store = CaseStore(tmp_path / "boundary.sqlite")
    assert store.observe({
        "timestamp": stamp,
        "request": {"authId": "auth_boundary", "cardId": "card_boundary",
                    "merchantId": "shop", "mcc": "5411", "amountMinor": 100, "deviceId": "d"},
        "result": {"status": "DECLINED", "modelScore": 0.95},
    }) == "case_auth_boundary"
    assert len(store.get_card_history("case_auth_boundary")) == 1


def test_high_score_opens_once_and_requires_review(tmp_path) -> None:
    store = CaseStore(tmp_path / "cases.sqlite")
    payload = {
        "timestamp": "2026-10-11T08:00:00Z",
        "request": {"authId": "auth_live_1", "cardId": "card_live_1",
                    "merchantId": "shop", "amountMinor": 100,
                    "deviceId": "new", "merchantRisk": 0.1},
        "result": {"status": "DECLINED", "modelScore": 0.95,
                   "modelReasonCodes": ["small_auths_1m", "device_novel"]},
    }
    assert store.observe(payload) == "case_auth_live_1"
    assert store.observe(payload) == "case_auth_live_1"
    assert len(store.list_cases()) == 1
    assert len(store.get_card_history("case_auth_live_1")) == 1
    with pytest.raises(ValueError, match="draft absent"):
        store.review("case_auth_live_1", "APPROVED", LEAD, "")
    result = build_graph(store).invoke({"case_id": "case_auth_live_1"})["result"]
    assert result["pattern"] == "unclassified"
    assert result["recommendedAction"] == "contact_customer"
    store.save_draft("case_auth_live_1", result, LEAD)
    store.review("case_auth_live_1", "APPROVED", LEAD, "seen")
    assert store.case("case_auth_live_1")["status"] == "APPROVED"
    with pytest.raises(ValueError, match="already reviewed"):
        store.review("case_auth_live_1", "REJECTED", LEAD, "")


def test_recent_small_authorizations_ground_card_testing_pattern(tmp_path) -> None:
    store = CaseStore(tmp_path / "cases.sqlite")
    for index in range(3):
        store.observe({
            "timestamp": f"2026-10-11T08:00:{index:02d}Z",
            "request": {"authId": f"auth_small_{index}", "cardId": "card_small",
                        "merchantId": "shop", "amountMinor": 100 + index,
                        "deviceId": "new"},
            "result": {"status": "DECLINED", "modelScore": 0.95 if index == 2 else 0.01,
                       "modelReasonCodes": []},
        })
    result = build_graph(store).invoke({"case_id": "case_auth_small_2"})["result"]
    assert result["pattern"] == "card_testing"
    assert len(result["claims"][0]["citations"]) == 3


def test_history_is_ordered_by_instant_when_timestamps_differ_in_precision(tmp_path) -> None:
    """Java's ``Instant.toString`` drops zero fractions, so text order is not time order."""
    store = CaseStore(tmp_path / "cases.sqlite")
    stamps = ("2026-10-11T08:00:00Z", "2026-10-11T08:00:00.500Z", "2026-10-11T08:00:00.500001Z")
    for index, stamp in enumerate(stamps):
        store.observe({
            "timestamp": stamp,
            "request": {"authId": f"auth_{index}", "cardId": "card_p", "merchantId": "shop",
                        "amountMinor": 100, "deviceId": "d"},
            "result": {"status": "DECLINED", "modelScore": 0.95},
        })

    def history(index: int) -> list[str]:
        return [row["transactionId"] for row in store.get_card_history(f"case_auth_{index}")]

    assert history(0) == ["auth_0"]  # later same-second events are not prior history
    assert history(1) == ["auth_0", "auth_1"]
    assert history(2) == ["auth_0", "auth_1", "auth_2"]
    assert [row["case_id"] for row in store.list_cases()] == [
        "case_auth_2", "case_auth_1", "case_auth_0"]


def _event(auth_id: str, stamp: str) -> dict:
    return {"timestamp": stamp,
            "request": {"authId": auth_id, "cardId": "card_x", "merchantId": "shop",
                        "amountMinor": 100, "deviceId": "d"},
            "result": {"status": "DECLINED", "modelScore": 0.95}}


def test_clamped_extreme_timestamps_sort_before_and_after_ordinary_ones(tmp_path) -> None:
    store = CaseStore(tmp_path / "cases.sqlite")
    for auth_id, stamp in (("auth_mid", "2026-10-11T08:00:00Z"),
                           ("auth_late", "9999-12-31T23:59:59-12:00"),
                           ("auth_early", "0001-01-01T00:00:00+14:00")):
        store.observe(_event(auth_id, stamp))
    history = [row["transactionId"] for row in store.get_card_history("case_auth_late")]
    assert history == ["auth_early", "auth_mid", "auth_late"]
    assert [row["case_id"] for row in store.list_cases()] == [
        "case_auth_late", "case_auth_mid", "case_auth_early"]
    # The original text is kept in the payload.
    assert store.get_card_history("case_auth_early")[0]["eventAt"] == "0001-01-01T00:00:00+14:00"


def test_rows_stored_before_normalization_are_rewritten_once(tmp_path) -> None:
    import sqlite3

    path = tmp_path / "legacy.sqlite"
    store = CaseStore(path)
    stamps = ("2026-10-11T08:00:00Z", "2026-10-11T08:00:00.500Z", "2026-10-11T08:00:00.500001Z")
    for index, stamp in enumerate(stamps):
        store.observe(_event(f"auth_{index}", stamp))
    # Simulate a store written before _sortable: raw Instant text and no migration record.
    with sqlite3.connect(path) as raw:
        for index, stamp in enumerate(stamps):
            raw.execute("UPDATE events SET event_at=? WHERE auth_id=?", (stamp, f"auth_{index}"))
            raw.execute("UPDATE cases SET created_at=? WHERE auth_id=?", (stamp, f"auth_{index}"))
        raw.execute("DROP TABLE case_store_migrations")
    assert [r["case_id"] for r in CaseStore(path).list_cases()][0] == "case_auth_2"

    reopened = CaseStore(path)
    assert [row["transactionId"] for row in reopened.get_card_history("case_auth_1")] == [
        "auth_0", "auth_1"]
    with sqlite3.connect(path) as raw:
        times = [r[0] for r in raw.execute("SELECT event_at FROM events ORDER BY auth_id")]
        assert times == ["2026-10-11T08:00:00.000000Z", "2026-10-11T08:00:00.500000Z",
                         "2026-10-11T08:00:00.500001Z"]
        assert raw.execute("SELECT count(*) FROM case_store_migrations").fetchone()[0] == 1
        # A later raw value is left alone: the migration does not run on every open.
        raw.execute("UPDATE events SET event_at='2026-10-11T08:00:00Z' WHERE auth_id='auth_0'")
    CaseStore(path)
    with sqlite3.connect(path) as raw:
        assert raw.execute("SELECT event_at FROM events WHERE auth_id='auth_0'").fetchone()[0] == (
            "2026-10-11T08:00:00Z")
