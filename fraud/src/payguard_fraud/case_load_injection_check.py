"""Injected PostgreSQL deadlock, driven into the case consumer during sustained load.

Implements `docs/CASE_STORE_LOAD_INJECTION_PROTOCOL.md`
(SHA-256 `e219ef88fee35aa040dd137d199ef1642bb2da913792656b13c80826cf544be9`), committed alone
before this checker existed. That file must not be edited; this module only carries out what
it already specifies, by **composing** the two checks it names rather than reimplementing
either:

- the sustained workload (card issuance, the 100/s scored window, twins, the concurrent
  analyst phase, replays, review races, drain and verification) is `case_load_check.py`'s own
  `Runner` and its phase methods, imported and called directly;
- the induction (a real PostgreSQL lock cycle between a separate injector session and the
  consumer's own transaction) is `case_deadlock_check.py`'s own `run_injection`, imported and
  called directly, repeatedly, from a background thread that runs for as long as the scored
  window does.

Why this exists: the 11 December sustained-load run lost 285 case-store events to an
unsupervised deadlock. The fix was retried in isolation afterwards and passed (one message,
no load). What stayed unknown is whether the same retry survives a *real* induced deadlock
while the sustained workload that caused the original failure is actually running -- batches
large, the analyst phase writing to the same tables, a retry replaying a whole batch rather
than one message. This checker answers exactly that, no more.

Usage (the disposable `p09load` stack and its host processes, including the case consumer,
must already be running -- see `docs/CASE_STORE_LOAD_PROTOCOL.md`'s set-up):

    PYTHONPATH=src .venv/bin/python -m payguard_fraud.case_load_injection_check \\
        --label first --out ../bench/case_store_load_injection --consumer-pid 45796 \\
        --consumer-log /path/to/cases_worker.log
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from payguard_fraud import case_deadlock_check as dlmod
from payguard_fraud import case_load_check as loadmod

PROTOCOL = "docs/CASE_STORE_LOAD_INJECTION_PROTOCOL.md"
PROTOCOL_SHA256 = "e219ef88fee35aa040dd137d199ef1642bb2da913792656b13c80826cf544be9"
REFERENCED_PROTOCOLS = {
    "docs/CASE_STORE_LOAD_PROTOCOL.md":
        "dcb9bba618b1e380601943e9b8ad96bac819f671b2f2d89bc0ddfa60cb43a186",
    "docs/CASE_STORE_DEADLOCK_INJECTION_PROTOCOL.md":
        "ddb6d92da85073a3120b20c49999db0b80e20254ef888645d7027588ff525ba4",
}

# Declared settings for the injection side, chosen after seeing the three prior runs this
# checker exists to connect. The workload side's settings all come from case_load_check.py
# unchanged, per the protocol's "incorporated by reference and not restated or altered".
INJECTION_MAX_ATTEMPTS = dlmod.MAX_ATTEMPTS
INJECTION_WALLCLOCK_BUDGET_S = float(loadmod.SCORED_SECONDS)


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested without a stack, a database or Kafka)
# ---------------------------------------------------------------------------

def evaluate_injection_criteria(facts: dict[str, Any]) -> list[loadmod.Criterion]:
    """L1-L3 over collected facts. Pure, mirrors I1/I2/I4 in case_deadlock_check.py."""
    return [
        loadmod.Criterion(
            "L1", "the consumer was genuinely the victim during the scored window "
            "(SQLSTATE 40P01/40001 in its own captured log)",
            facts["l1_retry_logged"] and facts["l1_sqlstate"] in {"40P01", "40001"},
            {"retry_logged": facts["l1_retry_logged"], "sqlstate": facts["l1_sqlstate"],
             "log_line": facts["l1_log_line"]}),
        loadmod.Criterion(
            "L2", "the retry fired and a later attempt succeeded",
            facts["l2_success_logged"]
            and facts["l2_success_attempt"] > facts["l2_first_attempt"],
            {"success_logged": facts["l2_success_logged"],
             "first_attempt": facts["l2_first_attempt"],
             "success_attempt": facts["l2_success_attempt"]}),
        loadmod.Criterion(
            "L3", "the consumer survived: same pid, alive before and after",
            facts["l3_pid_before"] == facts["l3_pid_after"]
            and facts["l3_alive_before"] and facts["l3_alive_after"],
            {"pid_before": facts["l3_pid_before"], "pid_after": facts["l3_pid_after"],
             "alive_before": facts["l3_alive_before"], "alive_after": facts["l3_alive_after"]}),
    ]


def verdict(c_checks: list[loadmod.Criterion], l_checks: list[loadmod.Criterion],
            l1_achieved: bool, valid: loadmod.Criterion,
            aborted: bool = False) -> tuple[str, int]:
    """Combines the original C1-C10 (C8 excluded once L1 holds) with L1-L3.

    - invalid (exit 2): the run aborted, or V1 (the base protocol's own validity floor) did
      not hold -- the workload was not exercised enough to say anything.
    - inconclusive (exit 3): L1 was never achieved. Not a pass, however clean C1-C10 look.
    - fail (exit 1): L1 holds but any other decision criterion does not. C8 cannot hold by
      construction (this check deliberately causes a deadlock) and is excluded from the
      decision -- but only once L1 shows the deadlock was the injected one.
    - pass (exit 0): L1 holds and every other decision criterion holds.
    """
    if aborted or not valid.ok:
        return "invalid", 2
    if not l1_achieved:
        return "inconclusive", 3
    decision = [c for c in c_checks if c.name != "C8"] + l_checks
    if all(c.ok for c in decision):
        return "pass", 0
    return "fail", 1


def injection_loop(
    dsn: str, producer: Any, run_nonce: str, consumer_log: Path,
    still_running: Callable[[], bool], max_attempts: int, wallclock_budget: float,
    inject: Callable[..., dlmod.AttemptRecord] = dlmod.run_injection,
    now: Callable[[], float] = time.monotonic,
) -> tuple[list[dlmod.AttemptRecord], bool, dlmod.AttemptRecord | None]:
    """Drives repeated induction attempts for as long as `still_running()` says to.

    Reuses `case_deadlock_check.run_injection` for the actual lock cycle -- the real
    mechanism, not a reimplementation. `inject` and `now` are dependency-injected so the
    looping and stopping logic is unit-testable with fakes; the real induction itself is
    exercised only by a scored run against a genuine PostgreSQL deadlock, exactly as
    `case_deadlock_check.py`'s own `run_injection` already is.
    """
    attempts: list[dlmod.AttemptRecord] = []
    i1_achieved = False
    winning: dlmod.AttemptRecord | None = None
    deadline = now() + wallclock_budget
    index = 0
    while index < max_attempts and still_running() and now() < deadline:
        record = inject(dsn, producer, run_nonce, index, consumer_log)
        attempts.append(record)
        index += 1
        if record.outcome == "consumer_victim":
            i1_achieved = True
            winning = record
            break
    return attempts, i1_achieved, winning


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    """Extends case_load_check's own parser rather than redeclaring the workload's settings."""
    parser = loadmod.build_parser()
    parser.description = ("Sustained load plus a deadlock deliberately driven into the case "
                          "consumer during the scored window")
    parser.set_defaults(out=Path("../bench/case_store_load_injection"))
    parser.add_argument("--consumer-pid", type=int, default=None,
                        help="defaults to auto-detecting the single running case_stream process")
    parser.add_argument("--consumer-log", type=Path, default=None,
                        help="defaults to auto-detecting the consumer's own stderr (fd 2) "
                             "target")
    parser.add_argument("--kafka-brokers", default="127.0.0.1:19094")
    parser.add_argument("--injection-max-attempts", type=int, default=INJECTION_MAX_ATTEMPTS)
    parser.add_argument("--injection-wallclock-budget", type=float,
                        default=INJECTION_WALLCLOCK_BUDGET_S)
    return parser


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka import Producer

    args = build_parser().parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    day = datetime.now().astimezone().strftime("%Y-%m-%d")
    target = loadmod.evidence_path(args.out, args.label, day)
    pids = loadmod.parse_pids(args.pids)
    commit = args.commit or loadmod.git_commit()
    dirty = dlmod.git_dirty_paths()
    threshold = json.loads(args.threshold_file.read_text())["lightgbm"]["cost_threshold"]

    consumer_pid = args.consumer_pid or dlmod.find_consumer_pid()
    if consumer_pid is None:
        raise SystemExit("could not find exactly one running case_stream process; "
                         "pass --consumer-pid (the run is invalid under the protocol "
                         "without it)")
    consumer_log = args.consumer_log or (
        Path(p) if (p := dlmod.consumer_log_fd_target(consumer_pid)) else None)
    if consumer_log is None or not consumer_log.exists():
        raise SystemExit("could not find the consumer's captured stderr; pass "
                         "--consumer-log (the run is invalid under the protocol without it)")

    runner = loadmod.Runner(args)

    def lock_owner() -> str:
        try:
            return (args.cpu_lock / "owner").read_text().strip()
        except OSError:
            return ""

    lock_at_start = lock_owner() == "p09_payguard"
    ledger = loadmod.connect(args.ledger_dsn)
    baseline = {
        "case_deadlocks": loadmod.scalar(ledger, """SELECT coalesce(deadlocks,0) FROM
            pg_stat_database WHERE datname='payguard_cases'""") or 0,
        "ledger_deadlocks": loadmod.scalar(ledger, """SELECT coalesce(deadlocks,0) FROM
            pg_stat_database WHERE datname='payguard'""") or 0,
        "case_backends": loadmod.scalar(ledger, """SELECT count(*) FROM pg_stat_activity
            WHERE datname='payguard_cases'""") or 0,
        "attempts_before_window": 0,
    }
    ledger.close()

    pid_before, alive_before = consumer_pid, dlmod.alive(consumer_pid)
    log_baseline = consumer_log.read_text(encoding="utf-8", errors="replace")

    started = datetime.now(UTC).isoformat()
    disk_thread = threading.Thread(target=runner.disk_loop, daemon=True)
    disk_thread.start()
    print(f"run {runner.run_id}: issuing {args.cards} synthetic cards", flush=True)
    runner.issue_cards()
    print(f"run {runner.run_id}: {len(runner.card_ids)} cards, warm-up {args.warmup} requests",
          flush=True)
    if runner.card_ids:
        runner.run_window(args.warmup, loadmod.WARMUP_RATE, runner.warmup, 8, False,
                          loadmod.WARMUP_TAG)

    ledger = loadmod.connect(args.ledger_dsn)
    baseline["attempts_before_window"] = loadmod.scalar(ledger,
        "SELECT count(*) FROM auth_attempts")
    ledger.close()

    analysts = [threading.Thread(target=runner.analyst_loop, args=(slot,), daemon=True)
               for slot in range(loadmod.ANALYST_THREADS)]
    for thread in analysts:
        thread.start()

    # -- scored window and the injection, concurrently -----------------------
    injection_producer = Producer({"bootstrap.servers": args.kafka_brokers})
    injection_nonce = uuid.uuid4().hex[:10]
    injection_attempts: list[dlmod.AttemptRecord] = []
    i1_achieved = False
    winning_attempt: dlmod.AttemptRecord | None = None

    print(f"run {runner.run_id}: scored window {args.rate}/s for {args.seconds}s, with the "
          f"deadlock injector running against pid {consumer_pid}", flush=True)
    window_start = time.monotonic()
    scored_thread = None
    if runner.card_ids:
        scored_thread = threading.Thread(
            target=runner.run_window,
            args=(int(args.rate * args.seconds), args.rate, runner.scored, args.threads, True,
                 loadmod.SCORED_TAG),
            daemon=True)
        scored_thread.start()

        def still_running() -> bool:
            return scored_thread.is_alive() and not runner.stop.is_set()

        injection_attempts, i1_achieved, winning_attempt = injection_loop(
            args.case_dsn, injection_producer, injection_nonce, consumer_log, still_running,
            args.injection_max_attempts, args.injection_wallclock_budget)
        scored_thread.join()
    runner.window_seconds = time.monotonic() - window_start
    print(f"run {runner.run_id}: window finished in {runner.window_seconds:.1f}s with "
          f"{len(runner.scored)} requests; injection attempts: "
          f"{dlmod.summarize_attempts(injection_attempts)}", flush=True)

    if not runner.stop.is_set():
        runner.replay_counts = runner.replays_and_changed_bodies()
        runner.review_races()
    runner.stop.set()
    for thread in analysts:
        thread.join(15)
    disk_thread.join(loadmod.DISK_SAMPLE_SECONDS + 2)

    print(f"run {runner.run_id}: draining up to {args.drain}s", flush=True)
    drained_after = None
    pattern = f"{loadmod.auth_prefix(runner.run_id)}%"
    expected = len({r.index for r in runner.scored if r.status == 200 and r.auth_status})
    deadline = time.monotonic() + args.drain
    while time.monotonic() < deadline:
        ledger = loadmod.connect(args.ledger_dsn)
        pending = loadmod.scalar(ledger, """SELECT count(*) FROM outbox
            WHERE payload->'request'->>'authId' LIKE %s AND published_at IS NULL""", (pattern,))
        ledger.close()
        case_db = loadmod.connect(args.case_dsn)
        events = loadmod.scalar(case_db, "SELECT count(*) FROM events WHERE auth_id LIKE %s",
                                (pattern,))
        case_db.close()
        if pending == 0 and events >= expected:
            drained_after = round(args.drain - (deadline - time.monotonic()), 1)
            break
        time.sleep(2)

    # Let the injector's own last message settle too, same as case_deadlock_check.py does.
    all_injection_auth_ids = [a.auth_id for a in injection_attempts]
    if all_injection_auth_ids:
        dlmod.wait_until(
            lambda: dlmod.collect_i3_facts(args.case_dsn, all_injection_auth_ids)["missing"] == 0,
            dlmod.SETTLE_TIMEOUT_S, dlmod.SETTLE_POLL_S)

    time.sleep(args.settle)  # declared settle before the connection-leak reading
    health = {
        "api": loadmod.call(*runner.api, "GET", "/health").status == 200,
        "case_api": loadmod.call(*runner.cases, "GET", "/health").status == 200,
        "scorer": loadmod.call(args.score_host, args.score_port, "GET", "/health").status == 200,
    }
    health.update({name: loadmod.alive(pid) for name, pid in pids.items()})
    baseline["cpu_lock_held"] = lock_at_start and lock_owner() == "p09_payguard"

    facts = loadmod.collect_facts(runner, args.ledger_dsn, args.case_dsn, baseline, threshold,
                                  health)
    c_checks = loadmod.evaluate_criteria(facts)
    valid = loadmod.validity(facts)

    log_after = consumer_log.read_text(encoding="utf-8", errors="replace")
    log_delta = log_after[len(log_baseline):] if log_after.startswith(log_baseline) else log_after
    parsed = dlmod.parse_consumer_log(log_delta)
    retries, successes = parsed["retries"], parsed["successes"]
    pid_after, alive_after = consumer_pid, dlmod.alive(consumer_pid)
    injection_i3 = (dlmod.collect_i3_facts(args.case_dsn, all_injection_auth_ids)
                   if all_injection_auth_ids else {"sent": 0, "missing": 0, "duplicated": 0,
                                                   "orphaned": 0, "counts": {}})

    l_facts = {
        "l1_retry_logged": bool(retries),
        "l1_sqlstate": dlmod.sqlstate_of_deadlock_detected()
        if retries and retries[0]["exception_class"] == "DeadlockDetected"
        else (dlmod.sqlstate_of_serialization_failure()
             if retries and retries[0]["exception_class"] == "SerializationFailure" else None),
        "l1_log_line": retries[0]["line"] if retries else None,
        "l2_success_logged": bool(successes),
        "l2_first_attempt": retries[0]["attempt"] if retries else 0,
        "l2_success_attempt": successes[-1]["attempt"] if successes else 0,
        "l3_pid_before": pid_before, "l3_pid_after": pid_after,
        "l3_alive_before": alive_before, "l3_alive_after": alive_after,
    }
    l_checks = evaluate_injection_criteria(l_facts)
    outcome, code = verdict(c_checks, l_checks, i1_achieved, valid, aborted=bool(runner.aborted))
    attempt_counts = dlmod.summarize_attempts(injection_attempts)

    evidence = {
        "check": "sustained load with a deadlock deliberately driven into the case consumer "
                 "during the scored window",
        "label": args.label,
        "run_id": runner.run_id,
        "injection_run_nonce": injection_nonce,
        "protocol": PROTOCOL,
        "protocol_sha256": PROTOCOL_SHA256,
        "referenced_protocols": REFERENCED_PROTOCOLS,
        "ran_from_commit": commit,
        "tree_dirty_at_run": dirty,
        "started_utc": started,
        "finished_utc": datetime.now(UTC).isoformat(),
        "verdict": outcome,
        "exit_code": code,
        "aborted": runner.aborted,
        "i1_achieved": i1_achieved,
        "injection_attempt_counts": attempt_counts,
        "injection_attempts": [{"index": a.index, "auth_id": a.auth_id, "case_id": a.case_id,
                               "outcome": a.outcome, "detail": a.detail}
                              for a in injection_attempts],
        "winning_injection_attempt": (
            {"index": winning_attempt.index, "auth_id": winning_attempt.auth_id,
             "case_id": winning_attempt.case_id} if winning_attempt else None),
        "injection_i3_detail": injection_i3,
        "consumer": {"pid_before": pid_before, "pid_after": pid_after,
                    "alive_before": alive_before, "alive_after": alive_after,
                    "log_path": str(consumer_log)},
        "consumer_log_delta": log_delta,
        "parsed_consumer_log": parsed,
        "synthetic_data": True,
        "not_a_capacity_claim": (
            "Functional and correctness check only, same as the workload it reuses. NOT a "
            "capacity, throughput or latency claim: the host was shared and busy, the load "
            "generator ran on the machine under test, and the second-machine ladder is still "
            "outstanding."),
        "declared_settings": {
            "cards": args.cards, "warmup_requests": args.warmup,
            "offered_rate_per_second": args.rate, "scored_seconds": args.seconds,
            "scored_threads": args.threads, "drain_seconds": args.drain,
            "settle_seconds": args.settle, "model_threshold": threshold,
            "injection_max_attempts": args.injection_max_attempts,
            "injection_wallclock_budget_seconds": args.injection_wallclock_budget,
        },
        "host_contention": args.contention_note,
        "cpu_lock": {"path": str(args.cpu_lock), "owner_expected": "p09_payguard",
                    "held_for_whole_scored_run": baseline["cpu_lock_held"]},
        "resources": {
            "disk_free_gib_at_start": round(runner.guard.start_gib, 3),
            "disk_free_gib_minimum": round(runner.guard.minimum_gib, 3),
            "disk_free_gib_at_end": round(loadmod.free_gib(), 3),
            "drained_after_seconds": drained_after,
        },
        "validity": {"name": valid.name, "title": valid.title, "ok": valid.ok,
                    "detail": valid.detail},
        "criteria": [{"name": c.name, "title": c.title, "ok": c.ok, "detail": c.detail,
                     "excluded_from_decision": c.name == "C8" and i1_achieved}
                    for c in c_checks],
        "injection_criteria": [{"name": c.name, "title": c.title, "ok": c.ok, "detail": c.detail}
                              for c in l_checks],
        "facts": facts,
        "observations": loadmod.observations(runner),
        "limits": [
            "One laptop, synthetic cards, companies and authorizations, no real fraud labels, "
            "no real network, no sign-in path, so no identity claim.",
            "The seven-year audit retention figure remains a placeholder.",
            "A pass shows that one induced deadlock was absorbed without loss under this "
            "workload on this host; it does not establish behaviour under many simultaneous "
            "conflicts, under a conflict outliving the attempt budget, or under a "
            "non-retryable fault, and it says nothing about alerting or about bounding a "
            "crash loop, neither of which exists.",
        ],
    }
    target.write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"verdict": outcome, "evidence": str(target), "i1_achieved": i1_achieved,
                      "injection_attempt_counts": attempt_counts,
                      "failed": [c.name for c in c_checks + l_checks
                                if not c.ok and not (c.name == "C8" and i1_achieved)]},
                     indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
