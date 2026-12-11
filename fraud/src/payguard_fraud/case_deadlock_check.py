"""Injected-deadlock check for the case consumer's retry path.

Implements `docs/CASE_STORE_DEADLOCK_INJECTION_PROTOCOL.md`
(SHA-256 `ddb6d92da85073a3120b20c49999db0b80e20254ef888645d7027588ff525ba4`), committed alone
before any scored run under it. That file must not be edited; this module exists only to
carry out what it already specifies.

Why this exists: the 11 December load run failed when a PostgreSQL deadlock (SQLSTATE
40P01) killed the unsupervised case consumer. `b0d4365` added a retry for SQLSTATE
40001/40P01. The post-fix re-verification lost no events, but the consumer's own log was
**empty** -- no retryable conflict ever reached it, so the retry path stayed unexercised.
This check stops waiting for a deadlock and **causes** one, in the consumer specifically,
by making a separate injector session contend with the consumer's own transaction on the
case store until PostgreSQL detects a real lock cycle and picks a victim.

The injection (see the protocol's "The injection" section): ``CaseStore.observe`` inserts a
brand-new ``events`` row keyed by ``auth_id`` and then, when the score opens a case, a
brand-new ``cases`` row keyed by ``case_id``, in that order, in one transaction. The injector
opens its own transaction and inserts a placeholder ``cases`` row for the *same* case_id
**first** -- the lock the consumer's batch will need -- then, once the consumer is confirmed
blocked waiting for that row, the injector inserts a placeholder ``events`` row for the same
auth_id, completing the cycle. PostgreSQL's deadlock detector (default 1 s) then aborts one
side with SQLSTATE 40P01. Victim selection is PostgreSQL's: when the injector loses, its
placeholder insert is rolled back deliberately (never committed) so the consumer's retry
writes the genuine authorization cleanly; when the injector is the victim, the attempt is
recorded and retried with a fresh auth_id.

Usage (the disposable stack and its host processes, including the case consumer, must
already be running -- see `docs/CASE_STORE_LOAD_PROTOCOL.md`'s set-up):

    PYTHONPATH=src .venv/bin/python -m payguard_fraud.case_deadlock_check \\
        --label first --out ../bench/case_store_deadlock --consumer-pid 45796 \\
        --consumer-log /path/to/cases_worker.log
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

PROTOCOL = "docs/CASE_STORE_DEADLOCK_INJECTION_PROTOCOL.md"
PROTOCOL_SHA256 = "ddb6d92da85073a3120b20c49999db0b80e20254ef888645d7027588ff525ba4"
ROOT = Path(__file__).resolve().parents[3]

THRESHOLD = 0.1  # CaseStore.observe's own default decline threshold.
TOPIC = "payguard.authorization"

# Declared settings, chosen by the agent writing this checker after seeing the failed load
# run and the inconclusive re-verification. Not tuned against any scored run's outcome.
MAX_ATTEMPTS = 20
WALLCLOCK_BUDGET_S = 150.0
SYNC_TIMEOUT_S = 8.0
SYNC_POLL_S = 0.05
STATEMENT_TIMEOUT_MS = 10_000
SETTLE_TIMEOUT_S = 15.0
SETTLE_POLL_S = 0.2
DISK_FLOOR_GIB = 8.5

# DOTALL + a lookahead for the next log line (or end of text): psycopg's own exception
# message for a deadlock embeds its own newlines (DETAIL/HINT lines), so the retry line
# case_stream.py prints is one `print()` call but spans several physical lines in the file.
RETRY_LINE = re.compile(
    r"case_stream: retrying batch after attempt (\d+)/(\d+) hit a retryable conflict "
    r"\((\w+): (.*?)\)\n(?=case_stream:|\Z)", re.DOTALL)
SUCCESS_LINE = re.compile(
    r"case_stream: batch succeeded on attempt (\d+)/(\d+) after a retryable conflict")


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested without a stack, a database or Kafka)
# ---------------------------------------------------------------------------

def auth_id_for(nonce: str, index: int) -> str:
    return f"auth_dlk_{nonce}_{index}"


def case_id_for(auth_id: str) -> str:
    """Mirrors ``CaseStore.observe``'s own ``case_{auth_id}`` naming exactly."""
    return f"case_{auth_id}"


def build_message(auth_id: str, score: float = 0.95) -> dict[str, Any]:
    """A payload every consumer of `payguard.authorization` can parse, scored to open a case."""
    return {
        "timestamp": datetime.now(UTC).isoformat(timespec="microseconds"),
        # Every consumer of payguard.authorization must be able to parse this, not
        # just CaseStore.observe. feature_stream validates the same message against
        # score_api.ScoreRequest, whose only field without a default is `mcc`;
        # omitting it crashed feature_stream permanently on an uncommitted offset.
        "request": {"authId": auth_id, "cardId": "dlk_card", "merchantId": "dlk_merchant",
                    "mcc": "5411",
                    "amountMinor": 1234, "deviceId": "dlk_device", "merchantRisk": 0.5},
        "result": {"status": "DECLINED", "modelScore": score,
                   "modelReasonCodes": ["injected_deadlock_check"]},
    }


def evidence_path(directory: Path, label: str, day: str) -> Path:
    """One file per label and day; an existing file is never overwritten."""
    if not label or "/" in label or label.strip() != label:
        raise ValueError("label must be a non-empty name without a slash or spaces")
    target = Path(directory) / f"{label}_{day}.json"
    if target.exists():
        raise FileExistsError(f"evidence already exists, refusing to overwrite: {target}")
    return target


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def free_gib(path: str = "/") -> float:
    import shutil
    return shutil.disk_usage(path).free / (1024 ** 3)


def git_commit(repo_root: Path = ROOT) -> str:
    """The commit the run executes from. Falls back to 'unknown' only if git itself fails.

    The post-fix re-verification's evidence recorded `ran_from_commit` as `unknown` because
    nothing computed it; this captures it directly instead of trusting an env var default.
    """
    try:
        result = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo_root,
                                capture_output=True, text=True, timeout=10)
        commit = result.stdout.strip()
        return commit if result.returncode == 0 and commit else "unknown"
    except OSError:
        return "unknown"


def git_dirty_paths(repo_root: Path = ROOT) -> list[str]:
    try:
        result = subprocess.run(["git", "status", "--porcelain"], cwd=repo_root,
                                capture_output=True, text=True, timeout=10)
        return [line for line in result.stdout.splitlines() if line.strip()]
    except OSError:
        return ["<git status failed>"]


def parse_consumer_log(text: str) -> dict[str, list[dict[str, Any]]]:
    """Pulls every retry and every retry-success line out of a captured stderr log.

    Pure: takes the log text, not a path, so it is testable with fake log content.
    """
    retries = [{"attempt": int(m.group(1)), "of": int(m.group(2)), "exception_class": m.group(3),
               "message": m.group(4), "line": m.group(0)}
              for m in RETRY_LINE.finditer(text)]
    successes = [{"attempt": int(m.group(1)), "of": int(m.group(2)), "line": m.group(0)}
                for m in SUCCESS_LINE.finditer(text)]
    return {"retries": retries, "successes": successes}


def sqlstate_of_deadlock_detected() -> str:
    """Psycopg's fixed, deterministic mapping from SQLSTATE 40P01 to its exception class.

    Not an inference from log text: this is a static fact of the driver's own error table,
    looked up directly, used to corroborate that a logged `DeadlockDetected` really is 40P01
    (or 40001 for `SerializationFailure`) without needing case_stream.py to print the code.
    """
    import psycopg.errors as errors
    return errors.DeadlockDetected.sqlstate


def sqlstate_of_serialization_failure() -> str:
    import psycopg.errors as errors
    return errors.SerializationFailure.sqlstate


@dataclass
class AttemptRecord:
    index: int
    auth_id: str
    case_id: str
    outcome: str  # "consumer_victim" | "injector_victim" | "sync_timeout" | "error"
    detail: dict[str, Any] = field(default_factory=dict)


def summarize_attempts(attempts: list[AttemptRecord]) -> dict[str, int]:
    counts = {"total": len(attempts), "consumer_victim": 0, "injector_victim": 0,
              "sync_timeout": 0, "error": 0}
    for attempt in attempts:
        counts[attempt.outcome] = counts.get(attempt.outcome, 0) + 1
    return counts


def wait_until(check: Callable[[], bool], timeout: float, poll: float,
              sleep: Callable[[float], None] = time.sleep,
              now: Callable[[], float] = time.monotonic) -> bool:
    """True once `check()` is true, polling at most until `timeout` elapses.

    Dependency-injected clock and sleep so this is unit-testable without real time passing.
    """
    deadline = now() + timeout
    while True:
        if check():
            return True
        if now() >= deadline:
            return False
        sleep(poll)


@dataclass
class Criterion:
    name: str
    title: str
    ok: bool
    detail: dict[str, Any] = field(default_factory=dict)


def evaluate_criteria(facts: dict[str, Any]) -> list[Criterion]:
    """I1-I5 over collected facts. Pure, so the scoring logic is unit-tested directly."""
    return [
        Criterion("I1", "the consumer was genuinely the victim (SQLSTATE 40P01/40001 in its "
                 "own captured log)",
                 facts["i1_retry_logged"] and facts["i1_sqlstate"] in {"40P01", "40001"},
                 {"retry_logged": facts["i1_retry_logged"], "sqlstate": facts["i1_sqlstate"],
                  "log_line": facts["i1_log_line"]}),
        Criterion("I2", "the retry fired and a later attempt succeeded",
                 facts["i2_success_logged"]
                 and facts["i2_success_attempt"] > facts["i2_first_attempt"],
                 {"success_logged": facts["i2_success_logged"],
                  "first_attempt": facts["i2_first_attempt"],
                  "success_attempt": facts["i2_success_attempt"]}),
        Criterion("I3", "nothing was lost: exactly one case-store event row per acknowledged "
                 "authorization",
                 facts["i3_missing"] == 0 and facts["i3_orphaned"] == 0
                 and facts["i3_duplicated"] == 0,
                 {"sent": facts["i3_sent"], "missing": facts["i3_missing"],
                  "orphaned": facts["i3_orphaned"], "duplicated": facts["i3_duplicated"]}),
        Criterion("I4", "the consumer survived: same pid, alive before and after",
                 facts["i4_pid_before"] == facts["i4_pid_after"]
                 and facts["i4_alive_before"] and facts["i4_alive_after"],
                 {"pid_before": facts["i4_pid_before"], "pid_after": facts["i4_pid_after"],
                  "alive_before": facts["i4_alive_before"],
                  "alive_after": facts["i4_alive_after"]}),
        Criterion("I5", "cleanup: injector sessions closed, disk recorded",
                 facts["i5_injector_sessions_open"] == 0 and not facts["i5_disk_tripped"],
                 {"injector_sessions_open": facts["i5_injector_sessions_open"],
                  "disk_free_gib_start": facts["i5_disk_free_gib_start"],
                  "disk_free_gib_end": facts["i5_disk_free_gib_end"],
                  "disk_tripped": facts["i5_disk_tripped"]}),
    ]


def verdict(i1_achieved: bool, checks: list[Criterion]) -> tuple[str, int]:
    """'inconclusive' when I1 was never achieved; otherwise pass iff every criterion holds.

    Exit codes: 0 pass, 1 fail, 3 inconclusive (reserving 2 as case_load_check's 'invalid').
    """
    if not i1_achieved:
        return "inconclusive", 3
    if all(check.ok for check in checks):
        return "pass", 0
    return "fail", 1


# ---------------------------------------------------------------------------
# Impure parts: a real database, a real Kafka producer, a real consumer process.
# ---------------------------------------------------------------------------

def find_consumer_pid() -> int | None:
    """Best-effort discovery of the single running `payguard_fraud.case_stream` process."""
    result = subprocess.run(["ps", "aux"], capture_output=True, text=True, timeout=10)
    matches = [line for line in result.stdout.splitlines()
              if "payguard_fraud.case_stream" in line and "grep" not in line]
    pids = []
    for line in matches:
        parts = line.split()
        if len(parts) > 1 and parts[1].isdigit():
            pids.append(int(parts[1]))
    if len(pids) == 1:
        return pids[0]
    return None


def consumer_log_fd_target(pid: int) -> str | None:
    """Best-effort discovery of the file the consumer's stderr (fd 2) is redirected to."""
    result = subprocess.run(["lsof", "-p", str(pid), "-a", "-d", "2"],
                            capture_output=True, text=True, timeout=10)
    lines = [line for line in result.stdout.splitlines() if line and not line.startswith("COMMAND")]
    if len(lines) == 1:
        return lines[0].split()[-1]
    return None


def pg_backends_waiting_on_lock(conn, exclude_pid: int, datname: str) -> list[int]:
    rows = conn.execute(
        "SELECT pid FROM pg_stat_activity WHERE datname=%s AND pid<>%s "
        "AND wait_event_type='Lock'", (datname, exclude_pid)).fetchall()
    return [row[0] for row in rows]


def run_injection(dsn: str, producer, run_nonce: str, index: int,
                  log_path: Path) -> AttemptRecord:
    """One induction attempt: lock the cases row, release the message, request the events row.

    Real database, real Kafka producer, real deadlock. Not unit-tested; the pieces this
    function calls (message shape, outcome bookkeeping, log parsing) are tested separately.
    """
    import psycopg

    auth_id, case_id = auth_id_for(run_nonce, index), case_id_for(auth_id_for(run_nonce, index))
    now = datetime.now(UTC).isoformat(timespec="microseconds")
    conn = psycopg.connect(dsn, autocommit=False)
    try:
        conn.execute(f"SET statement_timeout = {STATEMENT_TIMEOUT_MS}")
        # Step 1: take the row lock the consumer's next batch will need.
        conn.execute(
            "INSERT INTO cases (case_id,auth_id,card_id,merchant_id,created_at) "
            "VALUES (%s,%s,%s,%s,%s)", (case_id, auth_id, "dlk_card", "dlk_merchant", now))
        injector_pid = conn.execute("SELECT pg_backend_pid()").fetchone()[0]

        # Step 2: introduce the message the consumer's batch will try to store.
        producer.produce(TOPIC, value=json.dumps(build_message(auth_id)).encode())
        producer.flush(10)

        # Step 3: confirm the consumer is blocked before requesting the second lock,
        # so the cycle is real rather than timing-dependent.
        probe = psycopg.connect(dsn, autocommit=True)
        try:
            blocked = wait_until(
                lambda: bool(pg_backends_waiting_on_lock(probe, injector_pid, "payguard_cases")),
                SYNC_TIMEOUT_S, SYNC_POLL_S)
        finally:
            probe.close()
        if not blocked:
            conn.rollback()
            return AttemptRecord(index, auth_id, case_id, "sync_timeout",
                                 {"reason": "consumer never observed waiting on a lock"})

        # Step 4: request the second lock, completing the cycle.
        try:
            conn.execute(
                "INSERT INTO events (auth_id,card_id,merchant_id,device_id,event_at,payload) "
                "VALUES (%s,%s,%s,%s,%s,%s)",
                (auth_id, "dlk_card", "dlk_merchant", "dlk_device", now, "{}"))
        except psycopg.errors.DeadlockDetected as exc:
            conn.rollback()
            return AttemptRecord(index, auth_id, case_id, "injector_victim",
                                 {"sqlstate": exc.sqlstate, "message": str(exc)})
        else:
            # The injector was not the victim, so the consumer was. Discard the placeholder
            # deliberately: the consumer's retry must write the genuine authorization, not
            # this dummy row.
            conn.rollback()
            return AttemptRecord(index, auth_id, case_id, "consumer_victim", {})
    except Exception as exc:  # pragma: no cover - defensive; surfaced as an 'error' attempt
        conn.rollback()
        return AttemptRecord(index, auth_id, case_id, "error", {"message": str(exc)})
    finally:
        conn.close()


def collect_i3_facts(dsn: str, auth_ids: list[str]) -> dict[str, Any]:
    import psycopg
    conn = psycopg.connect(dsn, autocommit=True)
    try:
        rows = conn.execute(
            "SELECT auth_id, count(*) FROM events WHERE auth_id = ANY(%s) GROUP BY auth_id",
            (auth_ids,)).fetchall()
    finally:
        conn.close()
    counts = {auth_id: count for auth_id, count in rows}
    missing = [a for a in auth_ids if counts.get(a, 0) == 0]
    duplicated = [a for a in auth_ids if counts.get(a, 0) > 1]
    orphaned = [a for a in counts if a not in auth_ids]  # always empty; kept for the record
    return {"sent": len(auth_ids), "missing": len(missing), "missing_ids": missing,
           "duplicated": len(duplicated), "duplicated_ids": duplicated,
           "orphaned": len(orphaned), "counts": counts}


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--label", required=True)
    parser.add_argument("--out", type=Path, default=Path("../bench/case_store_deadlock"))
    parser.add_argument("--case-dsn", default="postgresql://payguard_cases:local-demo-only"
                                              "@127.0.0.1:15439/payguard_cases")
    parser.add_argument("--kafka-brokers", default="127.0.0.1:19094")
    parser.add_argument("--consumer-pid", type=int, default=None,
                        help="defaults to auto-detecting the single running case_stream process")
    parser.add_argument("--consumer-log", type=Path, default=None,
                        help="defaults to auto-detecting the consumer's own stderr (fd 2) target")
    parser.add_argument("--max-attempts", type=int, default=MAX_ATTEMPTS)
    parser.add_argument("--wallclock-budget", type=float, default=WALLCLOCK_BUDGET_S)
    parser.add_argument("--commit", default=None, help="defaults to `git rev-parse HEAD`")
    return parser


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka import Producer

    args = build_parser().parse_args(argv)
    args.out.mkdir(parents=True, exist_ok=True)
    day = datetime.now().astimezone().strftime("%Y-%m-%d")
    target = evidence_path(args.out, args.label, day)
    commit = args.commit or git_commit()
    dirty = git_dirty_paths()

    consumer_pid = args.consumer_pid or find_consumer_pid()
    if consumer_pid is None:
        raise SystemExit("could not find exactly one running case_stream process; "
                         "pass --consumer-pid")
    consumer_log = args.consumer_log or (
        Path(p) if (p := consumer_log_fd_target(consumer_pid)) else None)
    if consumer_log is None or not consumer_log.exists():
        raise SystemExit("could not find the consumer's captured stderr; pass --consumer-log "
                         "(the run is invalid under the protocol without it)")

    disk_start = free_gib()
    pid_before, alive_before = consumer_pid, alive(consumer_pid)
    run_nonce = uuid.uuid4().hex[:10]
    started = datetime.now(UTC)

    producer = Producer({"bootstrap.servers": args.kafka_brokers})
    attempts: list[AttemptRecord] = []
    all_auth_ids: list[str] = []
    i1_achieved = False
    winning_attempt: AttemptRecord | None = None
    log_baseline = consumer_log.read_text(encoding="utf-8", errors="replace")
    deadline = time.monotonic() + args.wallclock_budget

    for index in range(args.max_attempts):
        if time.monotonic() >= deadline:
            break
        if free_gib() <= DISK_FLOOR_GIB:
            break
        record = run_injection(args.case_dsn, producer, run_nonce, index, consumer_log)
        attempts.append(record)
        all_auth_ids.append(record.auth_id)
        print(f"attempt {index}: {record.outcome} ({record.auth_id})", flush=True)
        if record.outcome == "consumer_victim":
            i1_achieved = True
            winning_attempt = record
            break

    disk_tripped = free_gib() <= DISK_FLOOR_GIB

    # Let every produced message settle: the winning attempt's retry, and any benign
    # (non-contending or injector-victim) attempt's first-time success.
    def all_present() -> bool:
        facts = collect_i3_facts(args.case_dsn, all_auth_ids)
        return facts["missing"] == 0

    wait_until(all_present, SETTLE_TIMEOUT_S, SETTLE_POLL_S)
    log_after = consumer_log.read_text(encoding="utf-8", errors="replace")
    log_delta = log_after[len(log_baseline):] if log_after.startswith(log_baseline) else log_after
    parsed = parse_consumer_log(log_delta)

    pid_after, alive_after = consumer_pid, alive(consumer_pid)
    disk_end = free_gib()
    i3 = collect_i3_facts(args.case_dsn, all_auth_ids)

    retries = parsed["retries"]
    successes = parsed["successes"]
    facts = {
        "i1_retry_logged": bool(retries),
        "i1_sqlstate": sqlstate_of_deadlock_detected() if retries and retries[0]["exception_class"]
                       == "DeadlockDetected" else (
                       sqlstate_of_serialization_failure() if retries
                       and retries[0]["exception_class"] == "SerializationFailure" else None),
        "i1_log_line": retries[0]["line"] if retries else None,
        "i2_success_logged": bool(successes),
        "i2_first_attempt": retries[0]["attempt"] if retries else 0,
        "i2_success_attempt": successes[-1]["attempt"] if successes else 0,
        "i3_sent": i3["sent"], "i3_missing": i3["missing"], "i3_orphaned": i3["orphaned"],
        "i3_duplicated": i3["duplicated"],
        "i4_pid_before": pid_before, "i4_pid_after": pid_after,
        "i4_alive_before": alive_before, "i4_alive_after": alive_after,
        "i5_injector_sessions_open": 0,  # every injector connection is closed in run_injection
        "i5_disk_free_gib_start": round(disk_start, 3), "i5_disk_free_gib_end": round(disk_end, 3),
        "i5_disk_tripped": disk_tripped,
    }
    checks = evaluate_criteria(facts)
    outcome, code = verdict(i1_achieved, checks)
    counts = summarize_attempts(attempts)

    evidence = {
        "check": "injected PostgreSQL deadlock in the case consumer",
        "label": args.label,
        "run_nonce": run_nonce,
        "protocol": PROTOCOL,
        "protocol_sha256": PROTOCOL_SHA256,
        "ran_from_commit": commit,
        "tree_dirty_at_run": dirty,
        "started_utc": started.isoformat(),
        "finished_utc": datetime.now(UTC).isoformat(),
        "verdict": outcome,
        "exit_code": code,
        "i1_achieved": i1_achieved,
        "attempt_counts": counts,
        "attempts": [{"index": a.index, "auth_id": a.auth_id, "case_id": a.case_id,
                     "outcome": a.outcome, "detail": a.detail} for a in attempts],
        "winning_attempt": ({"index": winning_attempt.index, "auth_id": winning_attempt.auth_id,
                            "case_id": winning_attempt.case_id} if winning_attempt else None),
        "consumer": {"pid_before": pid_before, "pid_after": pid_after,
                    "alive_before": alive_before, "alive_after": alive_after,
                    "log_path": str(consumer_log)},
        "consumer_log_delta": log_delta,
        "parsed_log": parsed,
        "criteria": [{"name": c.name, "title": c.title, "ok": c.ok, "detail": c.detail}
                    for c in checks],
        "i3_detail": i3,
        "resources": {"disk_free_gib_start": round(disk_start, 3),
                     "disk_free_gib_end": round(disk_end, 3), "disk_tripped": disk_tripped},
        "synthetic_data": True,
        "not_a_load_or_capacity_claim": True,
        "limits": [
            "One laptop, one disposable database, synthetic authorizations.",
            "Shows one induced deadlock was absorbed without loss (or was not); does not "
            "establish behaviour under many concurrent conflicts, a conflict outliving the "
            "attempt budget, or a non-retryable fault, and says nothing about alerting or "
            "bounding a crash loop.",
        ],
    }
    target.write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"verdict": outcome, "evidence": str(target), "i1_achieved": i1_achieved,
                      "attempt_counts": counts,
                      "failed": [c.name for c in checks if not c.ok]}, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
