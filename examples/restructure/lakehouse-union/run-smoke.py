#!/usr/bin/env python3
"""Whole D2 regression path. Mutates its dedicated Compose project and volumes."""
import argparse
import json
import re
import subprocess
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml")]
FROZEN = (ROOT / "expected/frozen.rows").read_text().splitlines()
LATEST = (ROOT / "expected/latest.rows").read_text().splitlines()

parser = argparse.ArgumentParser()
parser.add_argument("--evidence", required=True, type=Path)
parser.add_argument("--rest-url", default="http://127.0.0.1:18084")
args = parser.parse_args()
args.evidence.mkdir(parents=True, exist_ok=True)
started = time.monotonic()


def save(name, value):
    (args.evidence / name).write_text(json.dumps(value, indent=2) + "\n")


def command(argv, name, timeout=180):
    result = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    (args.evidence / (name + ".log")).write_text(result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(f"{name} exited {result.returncode}; see evidence log")
    return result.stdout


def rest(path):
    with urllib.request.urlopen(args.rest_url + path, timeout=10) as response:
        return json.load(response)


def wait_until(name, read, predicate, timeout=180):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
        except (OSError, ValueError, subprocess.SubprocessError):
            last = None
        if predicate(last):
            return last
        time.sleep(2)
    raise RuntimeError(f"Timed out after {timeout}s waiting for {name}; last={last}")


def sql(name, label):
    return command([str(ROOT / "run-sql.sh"), name], label, timeout=150)


def table_rows(output):
    row_pattern = re.compile(
        r"\|\s*(ord-\d+)\s*\|\s*(cus-\d+)\s*\|\s*(\w+)\s*\|"
        r"\s*(\d+\.\d{2})\s*\|\s*(e\d+)\s*\|\s*(\d+)\s*\|"
        r"\s*(2026-\d\d-\d\d[ T]\d\d:\d\d:\d\d(?:\.\d+)?Z?)\s*\|"
    )
    rows = ["|".join(match.groups()) for match in row_pattern.finditer(output)]
    normalized = []
    for row in rows:
        fields = row.split("|")
        timestamp = fields[-1].replace(" ", "T")
        if not timestamp.endswith("Z"):
            timestamp += "Z"
        fields[-1] = re.sub(r"\.000Z$", "Z", timestamp)
        normalized.append("|".join(fields))
    rows = normalized
    return sorted(rows)


def union(label):
    output = sql("03-observe-union.sql", label)
    rows = table_rows(output)
    if len(rows) != 2:
        raise RuntimeError(f"Expected 2 full SQL rows for {label}; parsed {rows}")
    (args.evidence / (label + ".rows")).write_text("\n".join(rows) + "\n")
    return rows


def lake(label):
    output = command([str(ROOT / "observe-lake.sh")], label, timeout=75)
    rows = sorted(line.strip() for line in output.splitlines() if line.startswith("ord-"))
    (args.evidence / (label + ".rows")).write_text("\n".join(rows) + "\n")
    return rows


def metadata(label):
    output = command(["python3", str(ROOT / "observe_metadata.py")], label, timeout=75)
    value = json.loads(output)
    save(label + ".json", value)
    return value


def wait_job_state(job_id, state, limit):
    return wait_until(
        f"job {job_id}={state}", lambda: rest("/jobs/" + job_id),
        lambda job: bool(job and job.get("state") == state), timeout=limit,
    )


try:
    existing = command(COMPOSE + ["ps", "-a", "-q"], "empty-environment")
    if existing.strip():
        raise RuntimeError("Save results, run cleanup.sh, and start from an empty environment")
    command(COMPOSE + ["build", "jobmanager"], "build", timeout=900)
    command(COMPOSE + ["up", "-d", "--no-build"], "compose-up", timeout=120)
    overview = wait_until(
        "Flink TaskManager", lambda: rest("/overview"),
        lambda value: bool(value and value.get("taskmanagers", 0) > 0), timeout=90,
    )
    save("flink-overview.json", overview)

    sql("01-setup.sql", "setup")
    sql("02-write-initial.sql", "write-initial-e1-e2")
    tiering_start = command([str(ROOT / "start-tiering.sh")], "start-tiering-initial")
    matches = re.findall(r"[0-9a-f]{32}", tiering_start.lower())
    if not matches:
        raise RuntimeError("Could not extract Flink tiering job ID from start output")
    first_job_id = matches[-1]
    wait_job_state(first_job_id, "RUNNING", 180)
    wait_until("initial lake rows", lambda: lake("lake-initial-last"),
               lambda rows: rows == FROZEN, timeout=180)
    initial_union = union("union-initial")
    if initial_union != FROZEN:
        raise RuntimeError("Initial Fluss table rows differ from e1/e2 fixture: " + str(initial_union))
    first_snapshot = metadata("snapshot-initial")
    if first_snapshot.get("snapshot", {}).get("commitUser") != "__fluss_lake_tiering":
        raise RuntimeError("Initial snapshot is not marked as committed by Fluss tiering")

    cancel_output = command([str(ROOT / "cancel-tiering.sh"), first_job_id],
                            "cancel-tiering-initial", timeout=90)
    canceled = json.loads(cancel_output)
    if canceled.get("state") != "CANCELED":
        raise RuntimeError("Initial tiering job was not confirmed CANCELED")
    frozen_snapshot = metadata("snapshot-frozen")
    frozen_lake = lake("lake-frozen")
    if frozen_lake != FROZEN:
        raise RuntimeError("Lake rows changed after tiering was canceled")

    sql("04-write-updates.sql", "write-updates-e3-e4")
    fresh_union = union("union-fresh")
    stale_lake = lake("lake-stale")
    stale_snapshot = metadata("snapshot-stale")
    if fresh_union != LATEST:
        raise RuntimeError("Union rows do not match e3/e4 current values: " + str(fresh_union))
    if stale_lake != FROZEN:
        raise RuntimeError("Frozen Paimon rows differ from the e1/e2 snapshot: " + str(stale_lake))
    if stale_snapshot.get("snapshot_id") != frozen_snapshot.get("snapshot_id"):
        raise RuntimeError("Snapshot advanced while the initial tiering job was canceled")
    save("layer-comparison.json", {
        "frozen_snapshot_id": frozen_snapshot.get("snapshot_id"),
        "stale_snapshot_id": stale_snapshot.get("snapshot_id"),
        "lake_frozen": frozen_lake,
        "lake_after_e3_e4": stale_lake,
        "union_after_e3_e4": fresh_union,
        "interpretation": "With tiering canceled and the Paimon snapshot unchanged, the new PK values appear in the Fluss catalog union while the observed lake rows remain at e1/e2.",
    })

    tiering_start = command([str(ROOT / "start-tiering.sh")], "start-tiering-catchup")
    matches = re.findall(r"[0-9a-f]{32}", tiering_start.lower())
    if not matches:
        raise RuntimeError("Could not extract restarted Flink tiering job ID")
    second_job_id = matches[-1]
    wait_job_state(second_job_id, "RUNNING", 180)
    final_lake = wait_until("lake catches up to e3/e4", lambda: lake("lake-final-last"),
                            lambda rows: rows == LATEST, timeout=180)
    final_union = union("union-final")
    final_snapshot = metadata("snapshot-final")
    if final_union != LATEST:
        raise RuntimeError("Final Fluss catalog union differs from e3/e4: " + str(final_union))
    if final_snapshot.get("snapshot_id", 0) <= frozen_snapshot.get("snapshot_id", 0):
        raise RuntimeError("Caught-up snapshot ID did not advance beyond the frozen snapshot")

    save("summary.json", {
        "status": "core-path-executed",
        "author_review": "pending",
        "example_tested": True,
        "fluss": "1.0.0",
        "flink": overview.get("flink-version"),
        "paimon": "2.0.0",
        "initial_snapshot_id": first_snapshot.get("snapshot_id"),
        "frozen_snapshot_id": frozen_snapshot.get("snapshot_id"),
        "final_snapshot_id": final_snapshot.get("snapshot_id"),
        "frozen_lake_rows": frozen_lake,
        "fresh_union_rows": fresh_union,
        "stale_lake_rows_after_e3_e4": stale_lake,
        "final_lake_rows": final_lake,
        "final_union_rows": final_union,
        "elapsed_seconds": round(time.monotonic() - started, 2),
        "limits": [
            "Local shared filesystem only; object storage and multi-host access are untested.",
            "The lake is observed through Paimon Java API because Paimon 2.0 has no Flink 2.3 engine JAR in the pinned classpath.",
            "Fluss data is not deleted; this is not evidence of sole-history availability after retention.",
            "No end-to-end exactly-once, failure recovery, production freshness, permissions, or sizing claim.",
        ],
    })
    print("PASS: frozen Paimon rows, current Union Read, and tiering catch-up")
except Exception as error:
    save("failure.json", {"error": str(error)})
    raise
finally:
    logs = subprocess.run(COMPOSE + ["logs", "--no-color"], capture_output=True,
                         text=True, timeout=60)
    (args.evidence / "containers.log").write_text(logs.stdout + logs.stderr)
