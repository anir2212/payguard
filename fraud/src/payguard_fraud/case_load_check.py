"""Sustained-load functional check of the authorization path with the PostgreSQL case store.

This runner implements `docs/CASE_STORE_LOAD_PROTOCOL.md`, which was committed
alone before any scored run. It is a **functional and correctness** check, not a
capacity, throughput or latency check: the declared rate sits far below the known
knee, the load generator shares the laptop with every service, thirteen unrelated
containers run alongside it, and the second-machine ladder is still outstanding.
Timings it records are descriptive only and are not comparable with the dated
22 October 2026 ladder in `RESULTS.md`.

All data is synthetic: invented cards, merchants, devices and amounts from this
repository's own generator. No real fraud label, card network or external
service is involved, and the seven-year audit retention floor in the case store
remains a placeholder rather than an agreed policy.

Usage (the stack must already be running; see the protocol's set-up section):

    PYTHONPATH=src .venv/bin/python -m payguard_fraud.case_load_check \
        --label first --out ../bench/case_store_load
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import shutil
import subprocess
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.client import HTTPConnection
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Declared settings. Every number here comes from the frozen protocol.
# ---------------------------------------------------------------------------

PROTOCOL = "docs/CASE_STORE_LOAD_PROTOCOL.md"
CARDS = 3_000
COMPANIES = 10
WARMUP_REQUESTS = 300
WARMUP_RATE = 50.0
SCORED_RATE = 100.0
SCORED_SECONDS = 180
SCORED_THREADS = 24
TWIN_EVERY = 180
REPLAYS = 200
CHANGED_BODY = 50
REVIEW_RACES = 10
ANALYST_THREADS = 2
ANALYST_PAUSE = 1.0
DRAIN_SECONDS = 120
SETTLE_SECONDS = 30
REQUEST_BUDGET = 20_000
ROW_BUDGET = 200_000
DISK_FLOOR_GIB = 8.5
DISK_SAMPLE_SECONDS = 5.0
CLIENT_TIMEOUT = 10.0
MIN_CASES_FOR_VALIDITY = 1_000
MIN_ANALYST_CYCLES = 40
SCORED_TAG = "cl"
WARMUP_TAG = "wu"

# The same deterministic mix as bench/load_full.js, in kind.
AMOUNTS = (120, 450, 899, 1500, 2350, 4999, 12000, 35000, 80000)
COUNTRIES = ("SG", "SG", "SG", "SG", "MY", "SG", "ID", "SG", "GB", "SG")
MCCS = ("5411", "5812", "5999", "4111", "5732", "7995")
RISKS = (0.05, 0.1, 0.1, 0.2, 0.35, 0.6, 0.9)

LEDGER_TABLES = ("companies", "cards", "controls", "accounts", "journal_entries", "postings",
                 "authorizations", "auth_attempts", "idempotency", "outbox")
CASE_TABLES = ("events", "cases", "case_reviews", "case_audit")


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested without the stack)
# ---------------------------------------------------------------------------

def auth_id(run_id: str, index: int, tag: str = SCORED_TAG) -> str:
    return f"auth_{tag}_{run_id}_{index}"


def auth_prefix(run_id: str, tag: str = SCORED_TAG) -> str:
    return f"auth_{tag}_{run_id}_"


def key_prefix(run_id: str, tag: str = SCORED_TAG) -> str:
    return f"{tag}auth_{run_id}_"


def mixed_request(run_id: str, card_ids: list[str], index: int,
                  tag: str = SCORED_TAG) -> dict[str, Any]:
    """One deterministic authorization body for the given iteration index.

    Blocks of 8 iterations, one block in 25, are small-amount bursts on one card
    from a new device: the card-testing pattern the synthetic scorer notices.
    The warm-up uses its own tag so its authorization IDs and idempotency keys
    can never collide with the scored window's.
    """
    burst = (index // 8) % 25 == 0
    card = (index // 200) % len(card_ids) if burst else index % len(card_ids)
    country = COUNTRIES[(index // 10) % len(COUNTRIES)] if index % 10 == 3 else "SG"
    abroad = country != "SG"
    return {
        "authId": auth_id(run_id, index, tag),
        "cardId": card_ids[card],
        "merchantId": f"cl_merchant_{(index * 13) % 200}",
        "mcc": MCCS[index % len(MCCS)] if index % 9 == 0 else MCCS[card % len(MCCS)],
        "country": country,
        "currency": "SGD",
        "amountMinor": 100 + (index % 8) if burst else AMOUNTS[(index * 5) % len(AMOUNTS)],
        "deviceId": f"cl_new_device_{index}" if burst else f"cl_device_{card}",
        "latitude": 3.14 if abroad else 1.35,
        "longitude": 101.69 if abroad else 103.82,
        "merchantRisk": RISKS[(index * 11) % len(RISKS)],
        "priorRefundRatio": (index % 17) / 100,
        "idempotencyKey": f"{key_prefix(run_id, tag)}{index}",
    }


def is_twin(index: int, every: int = TWIN_EVERY) -> bool:
    """Twin slots release two byte-identical requests together."""
    return index % every == 0


def scored_request_count(rate: float, seconds: int, every: int = TWIN_EVERY) -> int:
    """Scheduled requests plus one extra for every twin slot.

    Index 0 is a twin slot, so a window of n requests has (n - 1) // every + 1
    of them. At the declared 100/s for 180 s that is 100 slots and 18,100
    requests, exactly as the protocol states.
    """
    scheduled = int(rate * seconds)
    if scheduled <= 0:
        return 0
    return scheduled + (scheduled - 1) // every + 1


def departure_times(start: float, rate: float, count: int) -> list[float]:
    """Fixed schedule: request i is due at start + i / rate."""
    if rate <= 0:
        raise ValueError("rate must be positive")
    return [start + index / rate for index in range(count)]


class Budget:
    """Hard cap on authorization requests, shared by every load thread."""

    def __init__(self, cap: int = REQUEST_BUDGET):
        self.cap = cap
        self.used = 0
        self.refused = 0
        self._lock = threading.Lock()

    def take(self, count: int = 1) -> bool:
        with self._lock:
            if self.used + count > self.cap:
                self.refused += count
                return False
            self.used += count
            return True


def free_gib(path: str = "/") -> float:
    return shutil.disk_usage(path).free / (1024 ** 3)


class DiskGuard:
    """Aborts the run before free disk reaches the declared floor."""

    def __init__(self, floor_gib: float = DISK_FLOOR_GIB,
                 sampler: Callable[[], float] = free_gib):
        self.floor_gib = floor_gib
        self.sampler = sampler
        self.start_gib = sampler()
        self.minimum_gib = self.start_gib
        self.tripped = False

    def sample(self) -> float:
        value = self.sampler()
        self.minimum_gib = min(self.minimum_gib, value)
        if value <= self.floor_gib:
            self.tripped = True
        return value


@dataclass
class Criterion:
    name: str
    title: str
    ok: bool
    detail: dict[str, Any] = field(default_factory=dict)


def evaluate_criteria(facts: dict[str, Any]) -> list[Criterion]:
    """The pre-registered pass criteria C1-C10 over collected facts. Pure."""
    scored = facts["scored_requests"]
    answered = facts["distinct_auth_ids"]
    return [
        Criterion("C1", "every scored request answered 200 APPROVED or DECLINED",
                  scored["sent"] == facts["scored_expected"]
                  and scored["ok"] == scored["sent"]
                  and scored["transport_failures"] == 0
                  and scored["http_errors"] == 0
                  and scored["bad_status"] == 0,
                  dict(scored, expected=facts["scored_expected"])),
        Criterion("C2", "one outbox row per authorization, all published",
                  facts["outbox_rows"] == answered
                  and facts["outbox_duplicate_auth_ids"] == 0
                  and facts["outbox_unpublished"] == 0
                  and facts["outbox_discarded"] == 0,
                  {"outbox_rows": facts["outbox_rows"], "expected": answered,
                   "duplicates": facts["outbox_duplicate_auth_ids"],
                   "unpublished": facts["outbox_unpublished"],
                   "discarded": facts["outbox_discarded"]}),
        Criterion("C3", "case-store events: nothing lost, nothing orphaned",
                  facts["event_rows"] == answered
                  and facts["events_not_sent"] == 0
                  and facts["auth_ids_without_event"] == 0,
                  {"event_rows": facts["event_rows"], "expected": answered,
                   "orphan_events": facts["events_not_sent"],
                   "missing_events": facts["auth_ids_without_event"]}),
        Criterion("C4", "cases open exactly for scores at or above the threshold",
                  facts["case_rows"] == facts["expected_cases"]
                  and facts["cases_not_expected"] == 0
                  and facts["expected_cases_missing"] == 0
                  and facts["cases_without_event"] == 0
                  and facts["duplicate_case_auth_ids"] == 0,
                  {"case_rows": facts["case_rows"], "expected": facts["expected_cases"],
                   "threshold": facts["threshold"],
                   "unexpected": facts["cases_not_expected"],
                   "missing": facts["expected_cases_missing"],
                   "without_event": facts["cases_without_event"],
                   "duplicate_auth_ids": facts["duplicate_case_auth_ids"]}),
        Criterion("C5", "exactly one case_opened audit row per case",
                  facts["case_opened_rows"] == facts["case_rows"]
                  and facts["case_opened_duplicates"] == 0
                  and facts["case_opened_without_case"] == 0,
                  {"case_opened_rows": facts["case_opened_rows"],
                   "cases": facts["case_rows"],
                   "duplicates": facts["case_opened_duplicates"],
                   "without_case": facts["case_opened_without_case"]}),
        Criterion("C6", "idempotency: rows, replays, changed bodies and twin races",
                  facts["idempotency_rows"] == facts["distinct_keys"]
                  and facts["replays_sent"] == REPLAYS
                  and facts["replays_identical"] == facts["replays_sent"]
                  and facts["changed_body_sent"] == CHANGED_BODY
                  and facts["changed_body_rejected"] == facts["changed_body_sent"]
                  and facts["twin_pairs"] == facts["twin_slots"]
                  and facts["twin_pairs_identical"] == facts["twin_pairs"]
                  and facts["twin_extra_attempts"] == 0,
                  {"idempotency_rows": facts["idempotency_rows"],
                   "distinct_keys": facts["distinct_keys"],
                   "replays_identical": facts["replays_identical"],
                   "replays_sent": facts["replays_sent"],
                   "changed_body_rejected": facts["changed_body_rejected"],
                   "changed_body_sent": facts["changed_body_sent"],
                   "twin_pairs_identical": facts["twin_pairs_identical"],
                   "twin_pairs": facts["twin_pairs"], "twin_slots": facts["twin_slots"],
                   "twin_extra_attempts": facts["twin_extra_attempts"]}),
        Criterion("C7", "ledger balanced, authorization and attempt rows agree",
                  facts["unbalanced_journals"] == 0
                  and facts["journals_with_one_posting"] == 0
                  and facts["authorization_rows"] == facts["approved_first_time"]
                  and facts["attempt_rows"] == facts["first_time_requests"],
                  {"unbalanced_journals": facts["unbalanced_journals"],
                   "journals_with_one_posting": facts["journals_with_one_posting"],
                   "authorization_rows": facts["authorization_rows"],
                   "approved_first_time": facts["approved_first_time"],
                   "attempt_rows": facts["attempt_rows"],
                   "first_time_requests": facts["first_time_requests"]}),
        Criterion("C8", "case store did not deadlock or leak connections",
                  facts["case_deadlocks_delta"] == 0
                  and facts["case_backends_after"] <= facts["case_backends_before"] + 1
                  and facts["services_healthy_after"],
                  {"case_deadlocks_delta": facts["case_deadlocks_delta"],
                   "case_backends_before": facts["case_backends_before"],
                   "case_backends_after": facts["case_backends_after"],
                   "services_healthy_after": facts["services_healthy_after"],
                   "service_health": facts["service_health"]}),
        Criterion("C9", "analyst drafts, reviews and review races under load",
                  facts["analyst_cycles"] >= MIN_ANALYST_CYCLES
                  and facts["reviewed_cases"] > 0
                  and facts["reviewed_cases_with_one_review"] == facts["reviewed_cases"]
                  and facts["reviewed_cases_still_open"] == 0
                  and facts["reviewed_cases_without_audit"] == 0
                  and facts["review_races"] == REVIEW_RACES
                  and facts["review_races_one_winner"] == facts["review_races"],
                  {"analyst_cycles": facts["analyst_cycles"],
                   "minimum_cycles": MIN_ANALYST_CYCLES,
                   "reviewed_cases": facts["reviewed_cases"],
                   "with_one_review": facts["reviewed_cases_with_one_review"],
                   "still_open": facts["reviewed_cases_still_open"],
                   "without_audit": facts["reviewed_cases_without_audit"],
                   "review_races_one_winner": facts["review_races_one_winner"],
                   "review_races": facts["review_races"]}),
        Criterion("C10", "row budget, disk floor and CPU lock held",
                  facts["requests_used"] <= REQUEST_BUDGET
                  and facts["cards_issued"] <= CARDS
                  and facts["rows_written"] <= ROW_BUDGET
                  and not facts["disk_tripped"]
                  and facts["cpu_lock_held_throughout"],
                  {"requests_used": facts["requests_used"],
                   "request_budget": REQUEST_BUDGET,
                   "cards_issued": facts["cards_issued"],
                   "rows_written": facts["rows_written"],
                   "row_budget": ROW_BUDGET,
                   "disk_minimum_gib": facts["disk_minimum_gib"],
                   "disk_floor_gib": DISK_FLOOR_GIB,
                   "disk_tripped": facts["disk_tripped"],
                   "cpu_lock_held_throughout": facts["cpu_lock_held_throughout"]}),
    ]


def validity(facts: dict[str, Any]) -> Criterion:
    """V1: too few opened cases, or a failed set-up, makes a run invalid."""
    return Criterion("V1", "enough cases opened, and every declared card issued",
                     facts["case_rows"] >= MIN_CASES_FOR_VALIDITY
                     and facts["cards_issued"] == facts["cards_declared"],
                     {"case_rows": facts["case_rows"], "minimum": MIN_CASES_FOR_VALIDITY,
                      "cards_issued": facts["cards_issued"],
                      "cards_declared": facts["cards_declared"]})


def verdict(checks: list[Criterion], valid: Criterion, aborted: bool = False) -> tuple[str, int]:
    """'invalid' beats 'fail' beats 'pass'; exit codes 0 pass, 1 fail, 2 invalid."""
    if aborted or not valid.ok:
        return "invalid", 2
    if all(check.ok for check in checks):
        return "pass", 0
    return "fail", 1


def evidence_path(directory: Path, label: str, day: str) -> Path:
    """One file per label and day; an existing file is never overwritten."""
    if not label or "/" in label or label.strip() != label:
        raise ValueError("label must be a non-empty name without a slash or spaces")
    target = Path(directory) / f"{label}_{day}.json"
    if target.exists():
        raise FileExistsError(f"evidence already exists, refusing to overwrite: {target}")
    return target


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(fraction * (len(ordered) - 1))))
    return ordered[index]


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def git_commit(repo_root: Path | None = None) -> str:
    """The commit the run executes from, via `git rev-parse HEAD`.

    The post-fix re-verification's evidence recorded `ran_from_commit` as `unknown`
    because the runner only ever read it from an environment variable nobody set,
    which defaulted silently to that string. This captures it directly instead,
    mirroring `case_deadlock_check.git_commit`. Falls back to 'unknown' only if git
    itself fails or the path is not a repository.
    """
    root = repo_root or Path(__file__).resolve().parents[3]
    try:
        result = subprocess.run(["git", "rev-parse", "HEAD"], cwd=root,
                                capture_output=True, text=True, timeout=10)
        commit = result.stdout.strip()
        return commit if result.returncode == 0 and commit else "unknown"
    except OSError:
        return "unknown"


def parse_pids(text: str) -> dict[str, int]:
    """'outbox:123,cases_worker:456' -> {'outbox': 123, 'cases_worker': 456}."""
    result: dict[str, int] = {}
    for item in (part.strip() for part in text.split(",") if part.strip()):
        name, _, number = item.partition(":")
        if not name or not number.isdigit():
            raise ValueError(f"expected name:pid, got {item!r}")
        result[name] = int(number)
    return result


# ---------------------------------------------------------------------------
# HTTP client: a fresh connection per request, so no keep-alive state can hide
# a failure. That costs time, which is one more reason the timings here are
# descriptive only.
# ---------------------------------------------------------------------------

@dataclass
class Reply:
    status: int
    body: str
    error: str | None
    seconds: float

    @property
    def payload(self) -> dict[str, Any]:
        return json.loads(self.body) if self.body else {}


def call(host: str, port: int, method: str, path: str,
         body: dict[str, Any] | None = None, timeout: float = CLIENT_TIMEOUT) -> Reply:
    started = time.perf_counter()
    encoded = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if encoded else {}
    connection = HTTPConnection(host, port, timeout=timeout)
    try:
        connection.request(method, path, body=encoded, headers=headers)
        response = connection.getresponse()
        text = response.read().decode()
        return Reply(response.status, text, None, time.perf_counter() - started)
    except Exception as error:  # noqa: BLE001 - every transport failure is recorded
        return Reply(0, "", f"{type(error).__name__}: {error}", time.perf_counter() - started)
    finally:
        try:
            connection.close()
        except Exception:  # noqa: BLE001 - closing a dead socket is not a result
            pass


# ---------------------------------------------------------------------------
# Load phases
# ---------------------------------------------------------------------------

@dataclass
class Record:
    index: int
    status: int
    auth_status: str | None
    model_score: float | None
    model_action: str | None
    seconds: float
    lateness: float
    error: str | None
    body: str


class Runner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.run_id = args.run_id or uuid.uuid4().hex[:10]
        self.api = (args.api_host, args.api_port)
        self.cases = (args.case_host, args.case_port)
        self.budget = Budget(args.request_budget)
        self.guard = DiskGuard(args.disk_floor)
        self.card_ids: list[str] = []
        self.setup_errors: list[str] = []
        self.scored: list[Record] = []
        self.warmup: list[Record] = []
        self.twin_results: list[tuple[str, str]] = []
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.analyst_cycles = 0
        self.analyst_skips = 0
        self.reviewed_cases: list[str] = []
        self.race_results: list[tuple[int, int]] = []
        self.disk_samples: list[float] = []
        self.aborted: str | None = None
        self.scored_expected = scored_request_count(args.rate, args.seconds)
        self.window_seconds = 0.0
        self.replay_counts = (0, 0, 0, 0)

    # -- helpers ---------------------------------------------------------
    def api_call(self, method: str, path: str, body: dict | None = None) -> Reply:
        return call(*self.api, method, path, body, self.args.timeout)

    def case_call(self, method: str, path: str, body: dict | None = None) -> Reply:
        return call(*self.cases, method, path, body, self.args.timeout)

    def record(self, index: int, reply: Reply, lateness: float) -> Record:
        payload: dict[str, Any] = {}
        if reply.status == 200 and reply.body:
            try:
                payload = reply.payload
            except json.JSONDecodeError:
                payload = {}
        return Record(index, reply.status, payload.get("status"), payload.get("modelScore"),
                      payload.get("modelAction"), reply.seconds, lateness, reply.error,
                      reply.body)

    # -- phases ----------------------------------------------------------
    def issue_cards(self) -> None:
        parts: list[list[int]] = [[] for _ in range(16)]
        for index in range(self.args.cards):
            parts[index % 16].append(index)

        def worker(part: list[int]) -> None:
            for index in part:
                if self.stop.is_set():
                    return
                try:
                    issued = self.api_call("POST", "/v1/cards", {
                        "companyId": f"cl_company_{self.run_id}_{index % COMPANIES}",
                        "holder": f"Synthetic Load Holder {index}",
                        "currency": "SGD", "limitMinor": 100_000_000,
                        "idempotencyKey": f"clissue_{self.run_id}_{index}",
                    })
                    if issued.status != 201:
                        raise RuntimeError(f"issue {issued.status} {issued.error} {issued.body}")
                    card_id = issued.payload["reference"]
                    state = self.api_call("PATCH", f"/v1/cards/{card_id}/state", {
                        "state": "ACTIVE", "idempotencyKey": f"clact_{self.run_id}_{index}"})
                    if state.status != 200:
                        raise RuntimeError(f"activate {state.status} {state.body}")
                    controls = self.api_call("PUT", f"/v1/cards/{card_id}/controls", {
                        "controls": {"velocityCount": 100_000, "velocitySeconds": 60},
                        "idempotencyKey": f"clctl_{self.run_id}_{index}"})
                    if controls.status != 200:
                        raise RuntimeError(f"controls {controls.status} {controls.body}")
                except Exception as error:  # noqa: BLE001 - recorded, run becomes invalid
                    with self.lock:
                        self.setup_errors.append(f"card {index}: {error}")
                    continue
                with self.lock:
                    self.card_ids.append(card_id)

        threads = [threading.Thread(target=worker, args=(part,), daemon=True)
                   for part in parts if part]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.card_ids.sort()

    def send_authorization(self, index: int, lateness: float, tag: str) -> Record | None:
        if not self.budget.take():
            self.stop.set()
            self.aborted = self.aborted or "request budget exhausted"
            return None
        body = mixed_request(self.run_id, self.card_ids, index, tag)
        return self.record(index, self.api_call("POST", "/v1/authorizations", body), lateness)

    def run_window(self, count: int, rate: float, sink: list[Record], threads: int,
                   twins: bool, tag: str) -> None:
        start = time.monotonic()
        schedule = departure_times(start, rate, count)
        counter = itertools.count()

        def worker() -> None:
            while not self.stop.is_set():
                index = next(counter)
                if index >= count:
                    return
                due = schedule[index]
                delay = due - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                lateness = time.monotonic() - due
                if twins and is_twin(index):
                    second: list[Record] = []

                    def twin(slot: int = index, late: float = lateness,
                             sink_second: list[Record] = second) -> None:
                        reply = self.send_authorization(slot, late, tag)
                        if reply:
                            sink_second.append(reply)

                    partner = threading.Thread(target=twin, daemon=True)
                    partner.start()
                    first = self.send_authorization(index, lateness, tag)
                    partner.join(self.args.timeout + 5)
                    with self.lock:
                        if first:
                            sink.append(first)
                        sink.extend(second)
                        if first and second:
                            self.twin_results.append((first.body, second[0].body))
                else:
                    result = self.send_authorization(index, lateness, tag)
                    if result:
                        with self.lock:
                            sink.append(result)

        pool = [threading.Thread(target=worker, daemon=True) for _ in range(threads)]
        for thread in pool:
            thread.start()
        for thread in pool:
            thread.join()

    def analyst_loop(self, slot: int) -> None:
        while not self.stop.is_set():
            listed = self.case_call("GET", "/cases")
            if listed.status != 200:
                self.skip()
                continue
            open_cases = [row["case_id"] for row in listed.payload
                          if row["status"] == "OPEN" and not row["draft"]]
            picked = open_cases[slot::ANALYST_THREADS][:1]
            if not picked:
                self.skip()
                continue
            case_id = picked[0]
            viewed = self.case_call("GET", f"/cases/{case_id}")
            drafted = self.case_call("POST", f"/cases/{case_id}/draft")
            if viewed.status != 200 or drafted.status != 200:
                self.skip()
                continue
            reviewed = self.case_call("POST", f"/cases/{case_id}/review",
                                      {"decision": "APPROVED",
                                       "note": f"synthetic load check {self.run_id}"})
            if reviewed.status != 200:
                self.skip()
                continue
            with self.lock:
                self.analyst_cycles += 1
                self.reviewed_cases.append(case_id)
            time.sleep(ANALYST_PAUSE)

    def skip(self) -> None:
        with self.lock:
            self.analyst_skips += 1
        time.sleep(ANALYST_PAUSE)

    def disk_loop(self) -> None:
        while not self.stop.is_set():
            value = self.guard.sample()
            with self.lock:
                self.disk_samples.append(round(value, 3))
            if self.guard.tripped:
                self.aborted = (f"disk watchdog: free space reached {value:.2f} GiB, "
                                f"floor {self.args.disk_floor} GiB")
                self.stop.set()
                return
            time.sleep(DISK_SAMPLE_SECONDS)

    def replays_and_changed_bodies(self) -> tuple[int, int, int, int]:
        """Identical replays must repeat the stored answer; changed bodies must be 400."""
        originals: dict[int, str] = {}
        for record in self.scored:
            if record.status == 200 and record.auth_status:
                originals.setdefault(record.index, record.body)
        ordered = sorted(originals)
        identical = 0
        chosen = ordered[:REPLAYS]
        for index in chosen:
            if not self.budget.take():
                break
            body = mixed_request(self.run_id, self.card_ids, index, SCORED_TAG)
            reply = self.api_call("POST", "/v1/authorizations", body)
            if reply.status == 200 and reply.body == originals[index]:
                identical += 1
        rejected = 0
        changed = ordered[REPLAYS:REPLAYS + CHANGED_BODY]
        for index in changed:
            if not self.budget.take():
                break
            body = mixed_request(self.run_id, self.card_ids, index, SCORED_TAG)
            body["amountMinor"] = int(body["amountMinor"]) + 1
            if self.api_call("POST", "/v1/authorizations", body).status == 400:
                rejected += 1
        return len(chosen), identical, len(changed), rejected

    def review_races(self) -> None:
        """Two simultaneous reviews of one drafted case: exactly one must win."""
        listed = self.case_call("GET", "/cases")
        if listed.status != 200:
            return
        candidates = [row["case_id"] for row in listed.payload
                      if row["status"] == "OPEN" and not row["draft"]]
        for case_id in candidates:
            if len(self.race_results) >= REVIEW_RACES:
                return
            if self.case_call("POST", f"/cases/{case_id}/draft").status != 200:
                continue
            results: list[int] = []

            def attempt(target: str = case_id, sink: list[int] = results) -> None:
                reply = self.case_call("POST", f"/cases/{target}/review",
                                       {"decision": "REJECTED",
                                        "note": f"synthetic race {self.run_id}"})
                with self.lock:
                    sink.append(reply.status)

            pair = [threading.Thread(target=attempt, daemon=True) for _ in range(2)]
            for thread in pair:
                thread.start()
            for thread in pair:
                thread.join(self.args.timeout + 5)
            if len(results) == 2:
                self.race_results.append((results[0], results[1]))
                if 200 in results:
                    self.reviewed_cases.append(case_id)


# ---------------------------------------------------------------------------
# Verification
# ---------------------------------------------------------------------------

def connect(dsn: str):
    import psycopg

    return psycopg.connect(dsn, autocommit=True)


def scalar(connection, sql: str, params: tuple = ()) -> Any:
    with connection.cursor() as cursor:
        cursor.execute(sql, params)
        row = cursor.fetchone()
        return None if row is None else row[0]


def rows(connection, sql: str, params: tuple = ()) -> list[tuple]:
    with connection.cursor() as cursor:
        cursor.execute(sql, params)
        return cursor.fetchall()


def total_rows(connection, tables: tuple[str, ...]) -> dict[str, int]:
    return {table: scalar(connection, f"SELECT count(*) FROM {table}") for table in tables}


def collect_facts(runner: Runner, ledger_dsn: str, case_dsn: str, baseline: dict[str, int],
                  threshold: float, health: dict[str, bool]) -> dict[str, Any]:
    pattern = f"{auth_prefix(runner.run_id)}%"
    case_pattern = f"case_{auth_prefix(runner.run_id)}%"
    answered = [record for record in runner.scored
                if record.status == 200 and record.auth_status in {"APPROVED", "DECLINED"}]
    by_index: dict[int, Record] = {}
    for record in answered:
        by_index.setdefault(record.index, record)
    sent_ids = {auth_id(runner.run_id, index) for index in by_index}
    expected_cases = {auth_id(runner.run_id, index) for index, record in by_index.items()
                      if record.model_score is not None and record.model_score >= threshold}
    approved_first_time = sum(1 for record in by_index.values()
                              if record.auth_status == "APPROVED")

    ledger = connect(ledger_dsn)
    case_db = connect(case_dsn)
    try:
        outbox_rows = scalar(ledger, """SELECT count(*) FROM outbox
            WHERE payload->'request'->>'authId' LIKE %s""", (pattern,))
        outbox_distinct = scalar(ledger, """SELECT count(DISTINCT
            payload->'request'->>'authId') FROM outbox
            WHERE payload->'request'->>'authId' LIKE %s""", (pattern,))
        outbox_unpublished = scalar(ledger, """SELECT count(*) FROM outbox
            WHERE payload->'request'->>'authId' LIKE %s AND published_at IS NULL""", (pattern,))
        outbox_discarded = scalar(ledger, """SELECT count(*) FROM outbox
            WHERE payload->'request'->>'authId' LIKE %s AND discarded_at IS NOT NULL""",
            (pattern,))
        idempotency_rows = scalar(ledger, """SELECT count(*) FROM idempotency
            WHERE operation='authorize' AND request_key LIKE %s""",
            (f"{key_prefix(runner.run_id)}%",))
        authorization_rows = scalar(ledger, "SELECT count(*) FROM authorizations WHERE id LIKE %s",
                                    (pattern,))
        attempts_now = scalar(ledger, "SELECT count(*) FROM auth_attempts")
        unbalanced = scalar(ledger, """SELECT count(*) FROM (
            SELECT journal_id FROM postings GROUP BY journal_id
            HAVING sum(amount_minor) <> 0) unbalanced""")
        thin = scalar(ledger, """SELECT count(*) FROM (
            SELECT journal_id FROM postings GROUP BY journal_id HAVING count(*) < 2) thin""")
        case_deadlocks = scalar(ledger, """SELECT coalesce(deadlocks,0) FROM pg_stat_database
            WHERE datname='payguard_cases'""") or 0
        ledger_deadlocks = scalar(ledger, """SELECT coalesce(deadlocks,0) FROM pg_stat_database
            WHERE datname='payguard'""") or 0
        case_backends = scalar(ledger, """SELECT count(*) FROM pg_stat_activity
            WHERE datname='payguard_cases'""")
        ledger_totals = total_rows(ledger, LEDGER_TABLES)

        event_rows = scalar(case_db, "SELECT count(*) FROM events WHERE auth_id LIKE %s",
                            (pattern,))
        stored_events = {row[0] for row in rows(
            case_db, "SELECT auth_id FROM events WHERE auth_id LIKE %s", (pattern,))}
        stored_cases = {row[0] for row in rows(
            case_db, "SELECT auth_id FROM cases WHERE auth_id LIKE %s", (pattern,))}
        case_rows = scalar(case_db, "SELECT count(*) FROM cases WHERE auth_id LIKE %s",
                           (pattern,))
        cases_without_event = scalar(case_db, """SELECT count(*) FROM cases c
            WHERE c.auth_id LIKE %s AND NOT EXISTS (
                SELECT 1 FROM events e WHERE e.auth_id = c.auth_id)""", (pattern,))
        case_opened_rows = scalar(case_db, """SELECT count(*) FROM case_audit
            WHERE action='case_opened' AND case_id LIKE %s""", (case_pattern,))
        case_opened_distinct = scalar(case_db, """SELECT count(DISTINCT case_id) FROM case_audit
            WHERE action='case_opened' AND case_id LIKE %s""", (case_pattern,))
        case_opened_without_case = scalar(case_db, """SELECT count(*) FROM case_audit a
            WHERE a.action='case_opened' AND a.case_id LIKE %s AND NOT EXISTS (
                SELECT 1 FROM cases c WHERE c.case_id = a.case_id)""", (case_pattern,))
        reviewed = sorted(set(runner.reviewed_cases))
        with_one_review = still_open = without_audit = 0
        for case_id in reviewed:
            reviews = scalar(case_db, "SELECT count(*) FROM case_reviews WHERE case_id=%s",
                             (case_id,))
            status = scalar(case_db, "SELECT status FROM cases WHERE case_id=%s", (case_id,))
            audits = scalar(case_db, """SELECT count(*) FROM case_audit
                WHERE case_id=%s AND action='review_recorded'""", (case_id,))
            with_one_review += 1 if reviews == 1 else 0
            still_open += 1 if status == "OPEN" else 0
            without_audit += 0 if (audits or 0) >= 1 else 1
        case_totals = total_rows(case_db, CASE_TABLES)
    finally:
        ledger.close()
        case_db.close()

    attempt_rows = attempts_now - baseline["attempts_before_window"]
    replays_sent, replays_identical, changed_sent, changed_rejected = runner.replay_counts
    races_one_winner = sum(1 for pair in runner.race_results if sorted(pair) == [200, 400])
    # Rows this run wrote, not rows the databases happen to hold. See the baseline
    # capture above: whole-table counts accumulate across every check that reused
    # the stack, which is a property of the fixture, not of the run under test.
    rows_before = sum(baseline["ledger_rows"].values()) + sum(baseline["case_rows"].values())
    rows_written = max(0, (sum(ledger_totals.values()) + sum(case_totals.values())) - rows_before)
    return {
        "scored_expected": runner.scored_expected,
        "scored_requests": {
            "sent": len(runner.scored),
            "ok": sum(1 for r in runner.scored if r.status == 200),
            "transport_failures": sum(1 for r in runner.scored if r.status == 0),
            "http_errors": sum(1 for r in runner.scored if r.status not in (0, 200)),
            "bad_status": sum(1 for r in runner.scored if r.status == 200
                              and r.auth_status not in {"APPROVED", "DECLINED"}),
        },
        "distinct_auth_ids": len(sent_ids),
        "threshold": threshold,
        "expected_cases": len(expected_cases),
        "outbox_rows": outbox_rows,
        "outbox_duplicate_auth_ids": outbox_rows - outbox_distinct,
        "outbox_unpublished": outbox_unpublished,
        "outbox_discarded": outbox_discarded,
        "event_rows": event_rows,
        "events_not_sent": len(stored_events - sent_ids),
        "auth_ids_without_event": len(sent_ids - stored_events),
        "case_rows": case_rows,
        "cases_not_expected": len(stored_cases - expected_cases),
        "expected_cases_missing": len(expected_cases - stored_cases),
        "cases_without_event": cases_without_event,
        "duplicate_case_auth_ids": case_rows - len(stored_cases),
        "case_opened_rows": case_opened_rows,
        "case_opened_duplicates": case_opened_rows - case_opened_distinct,
        "case_opened_without_case": case_opened_without_case,
        "idempotency_rows": idempotency_rows,
        "distinct_keys": len(sent_ids),
        "replays_sent": replays_sent,
        "replays_identical": replays_identical,
        "changed_body_sent": changed_sent,
        "changed_body_rejected": changed_rejected,
        "twin_slots": sum(1 for index in by_index if is_twin(index)),
        "twin_pairs": len(runner.twin_results),
        "twin_pairs_identical": sum(1 for first, second in runner.twin_results
                                    if first == second),
        "twin_extra_attempts": max(0, attempt_rows - len(sent_ids)),
        "unbalanced_journals": unbalanced,
        "journals_with_one_posting": thin,
        "authorization_rows": authorization_rows,
        "approved_first_time": approved_first_time,
        "attempt_rows": attempt_rows,
        "first_time_requests": len(sent_ids),
        "case_deadlocks_delta": case_deadlocks - baseline["case_deadlocks"],
        "ledger_deadlocks_delta": ledger_deadlocks - baseline["ledger_deadlocks"],
        "case_backends_before": baseline["case_backends"],
        "case_backends_after": case_backends,
        "services_healthy_after": all(health.values()),
        "service_health": health,
        "analyst_cycles": runner.analyst_cycles,
        "analyst_skipped_cycles": runner.analyst_skips,
        "reviewed_cases": len(reviewed),
        "reviewed_cases_with_one_review": with_one_review,
        "reviewed_cases_still_open": still_open,
        "reviewed_cases_without_audit": without_audit,
        "review_races": len(runner.race_results),
        "review_races_one_winner": races_one_winner,
        "review_race_statuses": runner.race_results,
        "requests_used": runner.budget.used,
        "requests_refused_by_budget": runner.budget.refused,
        "cards_issued": len(runner.card_ids),
        "cards_declared": runner.args.cards,
        "card_setup_errors": runner.setup_errors[:20],
        "rows_written": rows_written,
        "ledger_table_rows": ledger_totals,
        "case_table_rows": case_totals,
        "disk_minimum_gib": round(runner.guard.minimum_gib, 3),
        "disk_tripped": runner.guard.tripped,
        "cpu_lock_held_throughout": baseline["cpu_lock_held"],
    }


def observations(runner: Runner) -> dict[str, Any]:
    answered = [r for r in runner.scored if r.status == 200]
    latencies = [r.seconds * 1000 for r in answered]
    lateness = [r.lateness * 1000 for r in runner.scored]
    actions: dict[str, int] = {}
    statuses: dict[str, int] = {}
    for record in runner.scored:
        actions[record.model_action or "none"] = actions.get(record.model_action or "none", 0) + 1
        statuses[record.auth_status or "none"] = statuses.get(record.auth_status or "none", 0) + 1
    warm_actions: dict[str, int] = {}
    for record in runner.warmup:
        key = record.model_action or "none"
        warm_actions[key] = warm_actions.get(key, 0) + 1
    return {
        "note": ("Observed on a contended host: thirteen unrelated containers and another "
                 "agent's work ran alongside, and the load generator shared this laptop with "
                 "every service. Descriptive only. NOT a capacity, throughput or latency claim, "
                 "and NOT comparable with the dated 22 October 2026 ladder in RESULTS.md."),
        "client": "one fresh HTTP connection per request, no keep-alive reuse",
        "scored_window_seconds": round(runner.window_seconds, 3),
        "completed_per_second": round(len(answered) / runner.window_seconds, 2)
        if runner.window_seconds > 0 else 0,
        "auth_ms": {"p50": round(percentile(latencies, 0.50), 3),
                    "p95": round(percentile(latencies, 0.95), 3),
                    "p99": round(percentile(latencies, 0.99), 3),
                    "max": round(max(latencies), 3) if latencies else 0},
        "schedule_lateness_ms": {"p50": round(percentile(lateness, 0.50), 3),
                                 "p95": round(percentile(lateness, 0.95), 3),
                                 "max": round(max(lateness), 3) if lateness else 0},
        "model_actions": actions,
        "decisions": statuses,
        "warmup_requests": len(runner.warmup),
        "warmup_model_actions": warm_actions,
    }


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Sustained-load functional check of the "
                                                 "authorization path with the PostgreSQL "
                                                 "case store")
    parser.add_argument("--label", required=True,
                        help="evidence label, for example 'first' or 'shakedown1'")
    parser.add_argument("--out", type=Path, default=Path("../bench/case_store_load"))
    parser.add_argument("--api-host", default="127.0.0.1")
    parser.add_argument("--api-port", type=int, default=8086)
    parser.add_argument("--case-host", default="127.0.0.1")
    parser.add_argument("--case-port", type=int, default=18087)
    parser.add_argument("--score-host", default="127.0.0.1")
    parser.add_argument("--score-port", type=int, default=18086)
    parser.add_argument("--ledger-dsn",
                        default="postgresql://payguard:local-demo-only@127.0.0.1:15439/payguard")
    parser.add_argument("--case-dsn", default="postgresql://payguard_cases:local-demo-only"
                                              "@127.0.0.1:15439/payguard_cases")
    parser.add_argument("--cards", type=int, default=CARDS)
    parser.add_argument("--rate", type=float, default=SCORED_RATE)
    parser.add_argument("--seconds", type=int, default=SCORED_SECONDS)
    parser.add_argument("--threads", type=int, default=SCORED_THREADS)
    parser.add_argument("--warmup", type=int, default=WARMUP_REQUESTS)
    parser.add_argument("--drain", type=int, default=DRAIN_SECONDS)
    parser.add_argument("--settle", type=int, default=SETTLE_SECONDS)
    parser.add_argument("--request-budget", type=int, default=REQUEST_BUDGET)
    parser.add_argument("--disk-floor", type=float, default=DISK_FLOOR_GIB)
    parser.add_argument("--timeout", type=float, default=CLIENT_TIMEOUT)
    parser.add_argument("--threshold-file", type=Path,
                        default=Path("artifacts") / "synthetic_results.json")
    parser.add_argument("--cpu-lock", type=Path, default=Path("../../../.agent_locks/cpu.lock"))
    parser.add_argument("--pids", default="", help="name:pid pairs checked for liveness at the end")
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--commit", default=None,
                        help="defaults to `git rev-parse HEAD`, not an unset env var")
    parser.add_argument("--protocol-sha256",
                        default=os.getenv("PAYGUARD_PROTOCOL_SHA256", "unknown"))
    parser.add_argument("--contention-note", default=os.getenv("PAYGUARD_CONTENTION_NOTE", ""))
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    # The evidence file carries the local (workspace) date, as every dated
    # section of RESULTS.md does; timestamps inside the file are UTC.
    day = datetime.now().astimezone().strftime("%Y-%m-%d")
    target = evidence_path(args.out, args.label, day)
    pids = parse_pids(args.pids)
    commit = args.commit or git_commit()
    threshold = json.loads(args.threshold_file.read_text())["lightgbm"]["cost_threshold"]

    runner = Runner(args)

    def lock_owner() -> str:
        try:
            return (args.cpu_lock / "owner").read_text().strip()
        except OSError:
            return ""

    lock_at_start = lock_owner() == "p09_payguard"
    ledger = connect(args.ledger_dsn)
    baseline = {
        "case_deadlocks": scalar(ledger, """SELECT coalesce(deadlocks,0) FROM pg_stat_database
            WHERE datname='payguard_cases'""") or 0,
        "ledger_deadlocks": scalar(ledger, """SELECT coalesce(deadlocks,0) FROM pg_stat_database
            WHERE datname='payguard'""") or 0,
        "case_backends": scalar(ledger, """SELECT count(*) FROM pg_stat_activity
            WHERE datname='payguard_cases'""") or 0,
        "attempts_before_window": 0,
        # Row totals before this run writes anything. The budget in the protocol
        # enumerates rows the run *creates* ("~3,000 cards, ~3,000 controls ...
        # ~18,400 outbox"), so it must be measured as a delta. Counting whole
        # tables charges a run for every row left behind by earlier checks, which
        # is what broke the budget once the disposable stack began being reused.
        "ledger_rows": total_rows(ledger, LEDGER_TABLES),
        "case_rows": {},
    }
    case_db_baseline = connect(args.case_dsn)
    try:
        baseline["case_rows"] = total_rows(case_db_baseline, CASE_TABLES)
    finally:
        case_db_baseline.close()
    ledger.close()

    started = datetime.now(UTC).isoformat()
    disk_thread = threading.Thread(target=runner.disk_loop, daemon=True)
    disk_thread.start()
    print(f"run {runner.run_id}: issuing {args.cards} synthetic cards", flush=True)
    runner.issue_cards()
    print(f"run {runner.run_id}: {len(runner.card_ids)} cards, warm-up {args.warmup} requests",
          flush=True)
    if runner.card_ids:
        runner.run_window(args.warmup, WARMUP_RATE, runner.warmup, 8, False, WARMUP_TAG)

    ledger = connect(args.ledger_dsn)
    baseline["attempts_before_window"] = scalar(ledger, "SELECT count(*) FROM auth_attempts")
    ledger.close()

    analysts = [threading.Thread(target=runner.analyst_loop, args=(slot,), daemon=True)
                for slot in range(ANALYST_THREADS)]
    for thread in analysts:
        thread.start()
    print(f"run {runner.run_id}: scored window {args.rate}/s for {args.seconds}s", flush=True)
    window_start = time.monotonic()
    if runner.card_ids:
        runner.run_window(int(args.rate * args.seconds), args.rate, runner.scored,
                          args.threads, True, SCORED_TAG)
    runner.window_seconds = time.monotonic() - window_start
    print(f"run {runner.run_id}: window finished in {runner.window_seconds:.1f}s with "
          f"{len(runner.scored)} requests", flush=True)

    if not runner.stop.is_set():
        runner.replay_counts = runner.replays_and_changed_bodies()
        runner.review_races()
    runner.stop.set()
    for thread in analysts:
        thread.join(15)
    disk_thread.join(DISK_SAMPLE_SECONDS + 2)

    print(f"run {runner.run_id}: draining up to {args.drain}s", flush=True)
    drained_after = None
    pattern = f"{auth_prefix(runner.run_id)}%"
    expected = len({r.index for r in runner.scored if r.status == 200 and r.auth_status})
    deadline = time.monotonic() + args.drain
    while time.monotonic() < deadline:
        ledger = connect(args.ledger_dsn)
        pending = scalar(ledger, """SELECT count(*) FROM outbox
            WHERE payload->'request'->>'authId' LIKE %s AND published_at IS NULL""", (pattern,))
        ledger.close()
        case_db = connect(args.case_dsn)
        events = scalar(case_db, "SELECT count(*) FROM events WHERE auth_id LIKE %s", (pattern,))
        case_db.close()
        if pending == 0 and events >= expected:
            drained_after = round(args.drain - (deadline - time.monotonic()), 1)
            break
        time.sleep(2)

    time.sleep(args.settle)  # declared settle before the connection-leak reading
    health = {
        "api": call(*runner.api, "GET", "/health").status == 200,
        "case_api": call(*runner.cases, "GET", "/health").status == 200,
        "scorer": call(args.score_host, args.score_port, "GET", "/health").status == 200,
    }
    health.update({name: alive(pid) for name, pid in pids.items()})
    baseline["cpu_lock_held"] = lock_at_start and lock_owner() == "p09_payguard"

    facts = collect_facts(runner, args.ledger_dsn, args.case_dsn, baseline, threshold, health)
    checks = evaluate_criteria(facts)
    valid = validity(facts)
    outcome, code = verdict(checks, valid, aborted=bool(runner.aborted))

    evidence = {
        "check": "full authorization path under sustained load with the PostgreSQL case store",
        "label": args.label,
        "run_id": runner.run_id,
        "protocol": PROTOCOL,
        "protocol_sha256": args.protocol_sha256,
        "ran_from_commit": commit,
        "started_utc": started,
        "finished_utc": datetime.now(UTC).isoformat(),
        "verdict": outcome,
        "exit_code": code,
        "aborted": runner.aborted,
        "synthetic_data": True,
        "not_a_capacity_claim": (
            "Functional and correctness check only. NOT a capacity, throughput or latency "
            "claim: the host was shared and busy (thirteen unrelated containers plus another "
            "agent working concurrently), the load generator ran on the machine under test, "
            "which is this project's own lesson 41h, and the second-machine ladder is still "
            "outstanding and person-dependent. The declared 100/s is about 14% of the "
            "22 October ~730/s knee and about 11% of the re-measured ~850-925/s best "
            "completed rate."),
        "scope_exclusions": [
            "No sign-in path: Dex, oauth2-proxy, the nginx gateway and the console were not "
            "running; the case API ran in local single-identity mode. No identity claim, and "
            "the 23 October identity results keep their own scope.",
            "Not a run of the packaged Compose stack: PostgreSQL, Redis and Kafka were the real "
            "Compose services, while the API, outbox publisher, scorer and both consumers ran "
            "as host processes from the same source and the same commands.",
            "Synthetic data only. No real fraud labels, no real card network, no external "
            "service and no independent validation.",
            "The seven-year audit retention floor remains a placeholder, not an agreed policy.",
        ],
        "declared_settings": {
            "cards": args.cards, "companies": COMPANIES,
            "warmup_requests": args.warmup, "warmup_rate_per_second": WARMUP_RATE,
            "offered_rate_per_second": args.rate, "scored_seconds": args.seconds,
            "scored_threads": args.threads, "twin_every": TWIN_EVERY,
            "replays": REPLAYS, "changed_body_requests": CHANGED_BODY,
            "review_races": REVIEW_RACES, "analyst_threads": ANALYST_THREADS,
            "drain_seconds": args.drain, "settle_seconds": args.settle,
            "request_budget": args.request_budget, "row_budget": ROW_BUDGET,
            "disk_floor_gib": args.disk_floor, "model_threshold": threshold,
            "minimum_cases_for_validity": MIN_CASES_FOR_VALIDITY,
            "minimum_analyst_cycles": MIN_ANALYST_CYCLES,
        },
        "host_contention": args.contention_note,
        "cpu_lock": {"path": str(args.cpu_lock), "owner_expected": "p09_payguard",
                     "held_for_whole_scored_run": baseline["cpu_lock_held"],
                     "unrelated_containers_still_running": True},
        "resources": {
            "disk_free_gib_at_start": round(runner.guard.start_gib, 3),
            "disk_free_gib_minimum": round(runner.guard.minimum_gib, 3),
            "disk_free_gib_at_end": round(free_gib(), 3),
            "disk_samples_gib": runner.disk_samples,
            "drained_after_seconds": drained_after,
        },
        "validity": {"name": valid.name, "title": valid.title, "ok": valid.ok,
                     "detail": valid.detail},
        "criteria": [{"name": c.name, "title": c.title, "ok": c.ok, "detail": c.detail}
                     for c in checks],
        "facts": facts,
        "observations": observations(runner),
    }
    target.write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"verdict": outcome, "evidence": str(target),
                      "failed": [c.name for c in checks if not c.ok]}, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
