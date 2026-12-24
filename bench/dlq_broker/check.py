"""Run the dead-letter broker check in docs/DLQ_BROKER_CHECK_PROTOCOL.md.

Host-side and standard library only. Run from the repository root:

    python3 bench/dlq_broker/check.py

Exit status: 0 pass, 1 fail, 2 invalid. Evidence goes to bench/dlq_broker/first_<date>.json
unless --output is given.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROTOCOL = ROOT / "docs" / "DLQ_BROKER_CHECK_PROTOCOL.md"
PROJECT = "p09dlq"
COMPOSE = ["docker", "compose", "-p", PROJECT, "--profile", "stream", "--profile", "packaged"]
IMAGE = "payguard-score:local"
SOURCE = "payguard.authorization"
GROUPS = {"feature_stream": "payguard-features-v1", "case_stream": "payguard-cases-v1"}
SERVICES = {"feature_stream": "features", "case_stream": "cases-worker"}
DISK_GATE_GIB = 20.0

KEY = b"dlqcheck-key-SENTINEL-K9"
SENTINELS = ["SENTINEL-K9", "SENTINEL-M1", "SENTINEL-M2", "SENTINEL-M3"]


def valid(auth_id: str, minute: int) -> bytes:
    request = {"authId": auth_id, "cardId": "dlqcheck-card", "merchantId": "dlqcheck-merchant",
               "mcc": "5411", "amountMinor": 1200, "deviceId": "dlqcheck-device"}
    return json.dumps({"request": request, "result": {"modelScore": 0.05},
                       "timestamp": f"2026-12-24T03:{minute:02d}:00Z"}).encode()


M1 = b"{not json SENTINEL-M1"
M2 = json.dumps({"request": {"authId": "dlq-m2", "note": "SENTINEL-M2"},
                 "timestamp": "2026-12-24T03:02:00Z"}).encode()
M3 = b"<<also not json SENTINEL-M3"


# --- pure evaluation, unit-tested in test_check.py -------------------------------------------

def copies_of(records: list[dict], original: dict, value: bytes) -> dict[str, int]:
    """Count correct copies of one original record per consumer; wrong copies count as -inf."""
    counts = {name: 0 for name in GROUPS}
    for record in records:
        headers = record["headers"]
        if (headers.get("dlq.original.partition") != str(original["partition"])
                or headers.get("dlq.original.offset") != str(original["offset"])):
            continue
        ok = (record["value_hex"] == value.hex() and record["key_hex"] == KEY.hex()
              and headers.get("dlq.original.topic") == SOURCE
              and bool(headers.get("dlq.error.class"))
              and headers.get("dlq.consumer") in counts)
        if not ok:
            return {"invalid_copy": record}  # type: ignore[dict-item]
        counts[headers["dlq.consumer"]] += 1
    return counts


def d2_holds(records: list[dict], m1: dict, m2: dict) -> tuple[bool, dict]:
    c1, c2 = copies_of(records, m1, M1), copies_of(records, m2, M2)
    exact = all(c.get(name) == 1 for c in (c1, c2) for name in GROUPS)
    return exact and len(records) == 4, {"m1_copies": c1, "m2_copies": c2,
                                         "records_in_topic": len(records)}


def parse_metrics(text: str) -> dict[str, float]:
    values = {}
    for line in text.splitlines():
        match = re.match(r"^(payguard_dead_letter_\w+)\{[^}]*\} (\S+)$", line)
        if match:
            values[match.group(1)] = float(match.group(2))
    return values


def halt_logged(log: str, offset: int) -> bool:
    return any("HALT" in line and f"offset={offset} " in line for line in log.splitlines())


def leaked(log: str) -> list[str]:
    return [sentinel for sentinel in SENTINELS if sentinel in log]


# --- side effects -------------------------------------------------------------------------------

def run(args: list[str], check: bool = True, timeout: int = 300) -> str:
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} exited {result.returncode}: {result.stderr[-2000:]}")
    return result.stdout


def probe(*args: str) -> dict:
    out = run(["docker", "run", "--rm", "--network", f"{PROJECT}_default", "-v",
               f"{ROOT / 'bench' / 'dlq_broker'}:/probe:ro", IMAGE, ".venv/bin/python",
               "/probe/probe.py", *args], timeout=120)
    return json.loads(out.strip().splitlines()[-1])


def produce(value: bytes) -> dict:
    return probe("produce", KEY.hex(), value.hex())


def container(service: str) -> str:
    return run(COMPOSE + ["ps", "-a", "-q", service]).strip()


def inspect(service: str, template: str) -> str:
    return run(["docker", "inspect", "--format", template, container(service)]).strip()


def logs(service: str) -> str:
    result = subprocess.run(["docker", "logs", container(service)], capture_output=True,
                            text=True, timeout=60)
    return result.stdout + result.stderr


def stored_auth_ids() -> list[str]:
    out = run(COMPOSE + ["exec", "-T", "postgres", "psql", "-U", "payguard", "-d",
                         "payguard_cases", "-At", "-c",
                         "SELECT auth_id FROM events ORDER BY auth_id"])
    return [line for line in out.splitlines() if line]


def scrape(service: str) -> dict[str, float]:
    out = run(COMPOSE + ["exec", "-T", service, ".venv/bin/python", "-c",
                         "import urllib.request;print(urllib.request.urlopen("
                         "'http://127.0.0.1:9108/', timeout=5).read().decode())"])
    return parse_metrics(out)


def free_gib() -> float:
    return round(shutil.disk_usage("/").free / 2**30, 2)


def wait_for(predicate, deadline_s: float, step: float = 3.0):
    start = time.monotonic()
    while True:
        value = predicate()
        if value or time.monotonic() - start >= deadline_s:
            return value, round(time.monotonic() - start, 1)
        time.sleep(step)


def committed(partition: int) -> dict[str, int]:
    raw = probe("committed", str(partition))
    return {name: raw[group] for name, group in GROUPS.items()}


def dlq_log_lines(text: str) -> list[str]:
    return [line for line in text.splitlines() if "dead-letter" in line or "HALT" in line]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output")
    options = parser.parse_args()
    today = dt.date.today().isoformat()
    output = Path(options.output) if options.output else (
        ROOT / "bench" / "dlq_broker" / f"first_{today}.json")
    evidence: dict = {
        "protocol": str(PROTOCOL.relative_to(ROOT)),
        "protocol_sha256": hashlib.sha256(PROTOCOL.read_bytes()).hexdigest(),
        "project_commit": run(["git", "rev-parse", "HEAD"]).strip(),
        "tree_clean_except_untracked": run(["git", "status", "--short", "-uno"]).strip() == "",
        "started_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "free_disk_gib_start": free_gib(), "criteria": {}, "steps": {},
    }
    criteria, steps = evidence["criteria"], evidence["steps"]

    def finish(verdict: str, code: int) -> int:
        evidence["verdict"] = verdict
        try:
            evidence["consumer_log_dead_letter_lines"] = {
                name: dlq_log_lines(logs(service)) for name, service in SERVICES.items()}
        except Exception as exc:  # noqa: BLE001 - evidence collection only
            evidence["log_collection_error"] = exc.__class__.__name__
        run(COMPOSE + ["down", "-v"], check=False)
        evidence["free_disk_gib_end"] = free_gib()
        evidence["finished_at"] = dt.datetime.now(dt.UTC).isoformat(timespec="seconds")
        output.write_text(json.dumps(evidence, indent=2) + "\n")
        print(json.dumps({"verdict": verdict, "criteria": {k: v["holds"]
                          for k, v in criteria.items()}, "evidence": str(output)}))
        return code

    if evidence["free_disk_gib_start"] < DISK_GATE_GIB:
        evidence["invalid_reason"] = f"free disk below {DISK_GATE_GIB} GiB"
        return finish("invalid", 2)
    try:
        run(COMPOSE + ["down", "-v"], check=False)
        run(COMPOSE + ["up", "-d", "--no-build", "features", "cases-worker"], timeout=600)
        running, _ = wait_for(lambda: all(
            inspect(s, "{{.State.Running}}") == "true" for s in SERVICES.values()), 120)
        if not running:
            raise RuntimeError("consumers did not reach running state")
    except Exception as exc:  # noqa: BLE001 - any start failure makes the attempt invalid
        evidence["invalid_reason"] = f"stack start: {exc}"[:2000]
        return finish("invalid", 2)

    # D1
    init_exit = inspect("kafka-init", "{{.State.ExitCode}}")
    topic = probe("topics")
    steps["topics_before"] = topic
    criteria["D1"] = {"holds": init_exit == "0" and topic.get("dlq_partitions") == 1
                      and topic.get("dlq_retention_ms") == "-1",
                      "kafka_init_exit": init_exit, "topic": topic}

    # Phase A
    v1 = produce(valid("dlq-v1", 0))
    m1 = produce(M1)
    m2 = produce(M2)
    v2 = produce(valid("dlq-v2", 3))
    steps["phase_a_produced"] = {"V1": v1, "M1": m1, "M2": m2, "V2": v2}
    partition = v2["partition"]
    same_partition = len({r["partition"] for r in (v1, m1, m2, v2)}) == 1
    offsets, waited = wait_for(lambda: (lambda c: c if all(o > v2["offset"] for o in c.values())
                                        else None)(committed(partition)), 90)
    steps["phase_a_committed"] = {"offsets": offsets or committed(partition), "waited_s": waited}
    dlq_a = probe("read-dlq")
    steps["phase_a_dlq"] = dlq_a
    d2, d2_detail = d2_holds(dlq_a["records"], m1, m2)
    criteria["D2"] = {"holds": d2 and same_partition, **d2_detail,
                      "same_partition": same_partition}
    ids_a = stored_auth_ids()
    criteria["D3"] = {"holds": bool(offsets) and {"dlq-v1", "dlq-v2"} <= set(ids_a)
                      and "dlq-m2" not in ids_a, "moved_past_v2_within_90s": bool(offsets),
                      "waited_s": waited, "stored_auth_ids": ids_a}
    metrics_a = {name: scrape(service) for name, service in SERVICES.items()}
    criteria["D4"] = {"holds": all(
        m.get("payguard_dead_letter_records_total") == 2
        and m.get("payguard_dead_letter_write_failures_total") == 0
        for m in metrics_a.values()), "metrics": metrics_a}

    # Phase B
    restarts_before = {n: int(inspect(s, "{{.RestartCount}}")) for n, s in SERVICES.items()}
    steps["delete"] = probe("delete-dlq")
    gone, waited_gone = wait_for(
        lambda: "payguard.authorization.dlq" not in probe("topics")["topics"], 60)
    steps["delete_confirmed"] = {"gone": bool(gone), "waited_s": waited_gone}
    m3 = produce(M3)
    v3 = produce(valid("dlq-v3", 5))
    m3_at = time.monotonic()
    steps["phase_b_produced"] = {"M3": m3, "V3": v3}
    time.sleep(max(0.0, 60 - (time.monotonic() - m3_at)))
    offsets_b = committed(partition)
    restarts_b = {n: int(inspect(s, "{{.RestartCount}}")) for n, s in SERVICES.items()}
    halts = {n: halt_logged(logs(s), m3["offset"]) for n, s in SERVICES.items()}
    ids_b = stored_auth_ids()
    still_absent = "payguard.authorization.dlq" not in probe("topics")["topics"]
    criteria["D5"] = {
        "holds": bool(gone) and still_absent and all(halts.values())
        and all(restarts_b[n] > restarts_before[n] for n in SERVICES)
        and all(o == m3["offset"] for o in offsets_b.values())
        and m3["partition"] == partition and "dlq-v3" not in ids_b,
        "halt_logged": halts, "restarts_before": restarts_before, "restarts_after": restarts_b,
        "committed_offsets": offsets_b, "m3_offset": m3["offset"],
        "topic_still_absent": still_absent, "v3_stored": "dlq-v3" in ids_b,
        "measured_after_s": round(time.monotonic() - m3_at, 1)}

    # Phase C: the exact command `make topics` uses for the dead-letter topic
    run(COMPOSE + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                   "kafka:9092", "--create", "--if-not-exists", "--topic",
                   "payguard.authorization.dlq", "--partitions", "1", "--replication-factor", "1",
                   "--config", "retention.ms=-1"])
    created_at = time.monotonic()

    def recovered():
        c = committed(partition)
        if not all(o > v3["offset"] for o in c.values()):
            return None
        if "dlq-v3" not in stored_auth_ids():
            return None
        records = probe("read-dlq")["records"]
        copies = copies_of(records, m3, M3)
        if "invalid_copy" in copies or not all(copies.get(n, 0) >= 1 for n in GROUPS):
            return None
        return {"committed": c, "m3_copies": copies, "records": records}

    done, waited_c = wait_for(recovered, 180, step=5.0)
    final_records = probe("read-dlq")["records"]
    criteria["D6"] = {"holds": bool(done), "waited_s": waited_c,
                      "within_s": round(time.monotonic() - created_at, 1),
                      "m3_copies": copies_of(final_records, m3, M3),
                      "committed_offsets": committed(partition)}
    steps["phase_c_dlq_records"] = final_records
    steps["metrics_after_recovery"] = {n: scrape(s) for n, s in SERVICES.items()}

    leaks = {n: leaked(logs(s)) for n, s in SERVICES.items()}
    criteria["D7"] = {"holds": not any(leaks.values()), "sentinels_found": leaks}

    passed = all(c["holds"] for c in criteria.values())
    return finish("pass" if passed else "fail", 0 if passed else 1)


if __name__ == "__main__":
    sys.exit(main())
