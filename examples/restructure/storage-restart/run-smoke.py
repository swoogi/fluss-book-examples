#!/usr/bin/env python3
"""Full TabletServer restart regression path; writes only inside its own Compose project."""
import argparse
from datetime import datetime, timezone
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parents[1] / 'common'))
from observation_deadline import seconds_left, wait_until
from order_rows import order_rows

COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml")]
TABLET_VOLUME = "fluss-book-storage-restart_tablet-data"
FLINK_IMAGE = "apache-fluss-book/flink:2.3.0-fluss-1.0.0-first-storage-java17"
EXPECTED = (ROOT.parent / "lakehouse-union/expected/frozen.rows").read_text().splitlines()
CONNECTION_OR_LEADER = re.compile(
    r"connection refused|connectexception|connection reset|failed to connect|"
    r"alive tablet server is empty|unknownhostexception|no route to host|leader.{0,40}(unavailable|not available|not leader)|"
    r"(unavailable|not available|not leader).{0,40}leader",
    re.IGNORECASE,
)
TERMINAL = {"FINISHED", "FAILED", "CANCELED"}


def save(name, value):
    path = args.evidence / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str) + "\n")


def save_text(name, value):
    path = args.evidence / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value)


def call(argv, name, timeout=120, env=None, expected=None):
    result = subprocess.run(argv, capture_output=True, text=True, timeout=timeout,
                           env=env, check=False)
    output = result.stdout + result.stderr
    save_text(name + ".log", output)
    if expected is None and result.returncode != 0:
        raise RuntimeError(f"{name} exited {result.returncode}; see {name}.log")
    return result, output


def rest(path, method=None, timeout=10):
    request = urllib.request.Request(args.rest_url + path, method=method)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read().decode("utf-8")
    return json.loads(raw) if raw else {}


def jobs(timeout=10):
    value = rest("/jobs/overview", timeout=timeout)
    return {job["jid"]: job for job in value.get("jobs", []) if "jid" in job}


def job_detail(job_id, timeout=10):
    return rest("/jobs/" + job_id, timeout=timeout)


def sql(name, label, timeout=90, deadline=None):
    env = os.environ.copy()
    env["SQL_CLIENT_TIMEOUT_SECONDS"] = str(timeout)
    host_timeout = timeout + 12 if deadline is None else min(timeout + 12, seconds_left(deadline))
    result, output = call([str(ROOT / "run-sql.sh"), name], label,
                          timeout=host_timeout, env=env, expected="caller-checks")
    return result, output


def inspect_tablet(label):
    ids_out, _ = call(COMPOSE + ["ps", "-a", "-q", "tablet-server"],
                      label + "-tablet-container-id")
    container_id = ids_out.stdout.strip().splitlines()[-1] if ids_out.stdout.strip() else None
    if not container_id:
        raise RuntimeError(f"No TabletServer container found for {label}")
    details_out, details_text = call(["docker", "inspect", container_id],
                                     label + "-tablet-inspect")
    details = json.loads(details_out.stdout)[0]
    mounts = [mount for mount in details.get("Mounts", [])
              if mount.get("Destination") == "/tmp/fluss/data"]
    if len(mounts) != 1 or mounts[0].get("Name") != TABLET_VOLUME:
        raise RuntimeError(f"Unexpected TabletServer data mount for {label}: {mounts}")
    volume_out, _ = call(["docker", "volume", "inspect", TABLET_VOLUME],
                         label + "-tablet-volume-inspect")
    state = details.get("State", {}).get("Status")
    snapshot = {
        "container_id": details.get("Id"),
        "container_name": details.get("Name"),
        "state": state,
        "image": details.get("Config", {}).get("Image"),
        "data_mount": mounts[0],
        "volume": json.loads(volume_out.stdout)[0],
    }
    save(label + "-tablet-identity.json", snapshot)
    save_text(label + "-tablet-inspect.raw.json", details_text)
    return snapshot


def save_jobs(label, job_ids, deadline=None):
    details = {}
    for job_id in sorted(job_ids):
        try:
            details[job_id] = job_detail(job_id, timeout=min(10, seconds_left(deadline)) if deadline else 10)
        except (OSError, ValueError, urllib.error.URLError):
            details[job_id] = {"unavailable": True}
    save(label, details)
    return details


def cancel_lingering_jobs(before_ids, label, deadline=None):
    def budget(limit):
        return min(limit, seconds_left(deadline)) if deadline is not None else limit

    discovery_end = time.monotonic() + budget(12)
    after = {}
    while time.monotonic() < discovery_end:
        try:
            after = jobs(timeout=budget(10))
        except (OSError, ValueError, urllib.error.URLError):
            after = {}
        new_ids = set(after) - before_ids
        if new_ids:
            break
        time.sleep(budget(1))
    new_ids = set(after) - before_ids
    states = save_jobs(label + "-job-states-before-cancel.json", new_ids, deadline)
    canceled = {}
    for job_id, detail in states.items():
        state = detail.get("state")
        if state and state not in TERMINAL:
            response, output = call(
                ["python3", "-c",
                 "import json,sys,urllib.request; "
                 "u=sys.argv[1]; q=urllib.request.Request(u, method='PATCH'); "
                 "print(urllib.request.urlopen(q, timeout=10).read().decode())",
                 args.rest_url + "/jobs/" + job_id + "?mode=cancel"],
                label + "-cancel-job-" + job_id, timeout=budget(15), expected="caller-checks")
            canceled[job_id] = {"cancel_request_exit": response.returncode, "response": output}
            final = wait_until("fault query job canceled/terminal",
                               lambda deadline: job_detail(job_id, timeout=min(10, seconds_left(deadline))),
                               lambda value: bool(value and value.get("state") in TERMINAL),
                               timeout=budget(30), retry_on=(OSError, ValueError, subprocess.SubprocessError))
            canceled[job_id]["final_state"] = final.get("state")
        else:
            canceled[job_id] = {"final_state": state}
    save(label + "-job-cancel-results.json", canceled)
    return new_ids, canceled


def wait_for_recovery(timeout=180):
    attempts = []

    def observe(deadline):
        attempt = {"attempt": len(attempts) + 1}
        attempts.append(attempt)
        label = f"recovery-attempt-{attempt['attempt']}"
        try:
            before = set(jobs(timeout=min(10, seconds_left(deadline))))
        except OSError as error:
            attempt["rest_error"] = str(error)
            return []
        limit = max(1, min(60, int(seconds_left(deadline))))
        try:
            result, output = sql("observe-current.sql", f"observe-recovered-attempt-{attempt['attempt']}",
                                 timeout=limit, deadline=deadline)
        except subprocess.TimeoutExpired as error:
            attempt["sql_error"] = str(error)
            rows = []
        else:
            rows = order_rows(output) if result.returncode == 0 else []
            attempt.update(exit_code=result.returncode, rows=rows)
        if rows != sorted(EXPECTED):
            cancel_lingering_jobs(before, label, deadline)
        return rows

    try:
        return wait_until("recovered e1/e2 rows", observe,
                          lambda rows: rows == sorted(EXPECTED), timeout)
    finally:
        save("recovery-attempts.json", attempts)


def run():
    ps, ps_output = call(COMPOSE + ["ps", "-a", "-q"], "preflight-containers")
    vols, vols_output = call(["docker", "volume", "ls", "-q", "--filter",
                              "label=com.docker.compose.project=fluss-book-storage-restart"],
                             "preflight-volumes")
    if ps.stdout.strip() or vols.stdout.strip():
        raise RuntimeError("Compose project is not empty; save evidence, then run cleanup.sh before retry")
    if not EXPECTED or len(EXPECTED) != 2:
        raise RuntimeError("Expected two frozen fixture rows from lakehouse-union/expected/frozen.rows")
    save_text("expected.rows", "\n".join(EXPECTED) + "\n")

    for image in ("apache/fluss:1.0.0", FLINK_IMAGE, "zookeeper:3.9.2"):
        call(["docker", "image", "inspect", image], "image-" + re.sub(r"[^a-zA-Z0-9]+", "-", image))
    call(["docker", "version"], "docker-version")
    call(["docker", "compose", "version"], "compose-version")
    host, host_output = call(["docker", "info", "--format", "{{json .}}"], "docker-host-info")
    try:
        info = json.loads(host.stdout)
        save("docker-host-resources.json", {
            key: info.get(key) for key in (
                "OperatingSystem", "Architecture", "NCPU", "MemTotal", "DockerRootDir")
        })
    except ValueError:
        save_text("docker-host-resources-unparsed.txt", host_output)

    ready, _ = call([str(ROOT / "start.sh"), "--rest-url", args.rest_url],
                    "compose-up", timeout=215)
    overview = json.loads(ready.stdout)
    save("flink-overview.json", overview)

    result, output = sql("01-setup.sql", "setup-ddl")
    if result.returncode:
        raise RuntimeError("DDL setup failed; see setup-ddl.log")
    result, output = sql("02-write-initial.sql", "write-initial-e1-e2")
    if result.returncode:
        raise RuntimeError("Initial synchronous e1/e2 write failed; see write-initial-e1-e2.log")
    before_jobs = set(jobs())
    result, output = sql("observe-current.sql", "observe-baseline")
    baseline = order_rows(output) if result.returncode == 0 else []
    save_text("baseline.rows", "\n".join(baseline) + ("\n" if baseline else ""))
    if result.returncode or baseline != sorted(EXPECTED):
        raise RuntimeError(f"Baseline SQL differs from fixed e1/e2 fixture: {baseline}")
    baseline_identity = inspect_tablet("before-stop")
    if baseline_identity["state"] != "running":
        raise RuntimeError(f"TabletServer is not running at baseline: {baseline_identity['state']}")
    save_jobs("baseline-job-states.json", set(jobs()) - before_jobs)

    call([str(ROOT / "stop-tablet-server.sh")], "stop-tablet-server", timeout=45)
    stopped_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    down_identity = inspect_tablet("during-stop")
    if down_identity["state"] != "exited":
        raise RuntimeError(f"TabletServer did not stop; observed {down_identity['state']}")
    if down_identity["data_mount"].get("Name") != baseline_identity["data_mount"].get("Name"):
        raise RuntimeError("TabletServer data volume changed at the stop boundary")

    before_fault_jobs = set(jobs())
    env = os.environ.copy()
    env["SQL_CLIENT_TIMEOUT_SECONDS"] = "35"
    fault, fault_output = call([str(ROOT / "run-sql.sh"), "observe-current.sql"],
                               "observe-while-down", timeout=48, env=env,
                               expected="bounded-failure")
    logs, logs_output = call(COMPOSE + ["logs", "--no-color", "--since", stopped_at,
                                        "coordinator-server", "tablet-server",
                                        "jobmanager", "taskmanager"],
                             "logs-during-stop", timeout=45, expected="service-stopped")
    if fault.returncode == 0:
        raise RuntimeError("Finite SQL read succeeded while TabletServer was stopped")
    if not CONNECTION_OR_LEADER.search(fault_output):
        raise RuntimeError("Fault SQL output lacks connection/leader/no-live-server diagnostic; timeout alone is not a pass")
    new_fault_jobs, cancel_results = cancel_lingering_jobs(before_fault_jobs, "fault-read")
    save("fault-read-classification.json", {
        "query_exit_code": fault.returncode,
        "tablet_process_state": down_identity["state"],
        "diagnostic_pattern": "connection-or-leader-unavailable-or-no-live-tablet",
        "diagnostic_observed": True,
        "new_flink_job_ids": sorted(new_fault_jobs),
        "job_cancellation": cancel_results,
        "timeout_alone_is_pass": False,
    })
    after_fault_jobs = jobs()
    save_jobs("job-states-after-fault-cancel.json", set(after_fault_jobs))

    call([str(ROOT / "start-tablet-server.sh")], "start-tablet-server", timeout=60)
    new_identity = inspect_tablet("after-restart")
    if new_identity["container_id"] != baseline_identity["container_id"]:
        raise RuntimeError("TabletServer container identity changed; expected start of the same container")
    if new_identity["data_mount"].get("Name") != baseline_identity["data_mount"].get("Name"):
        raise RuntimeError("TabletServer data volume identity changed across restart")
    if new_identity["state"] != "running":
        raise RuntimeError(f"TabletServer did not return to running state: {new_identity['state']}")

    recovered = wait_for_recovery()
    save_text("recovered.rows", "\n".join(recovered) + "\n")

    final_jobs = jobs()
    save_jobs("final-job-states.json", set(final_jobs))
    ps_after, _ = call(COMPOSE + ["ps", "-a", "--format", "json"], "containers-final")
    inspect_tablet("final")
    stats, stats_output = call(["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                               "docker-resource-snapshot", timeout=30, expected="may-have-no-container")
    save("runtime-summary.json", {
        "status": "core-path-executed",
        "example_tested": True,
        "technical_review": "pending",
        "author_review": "pending",
        "fluss_version": "1.0.0",
        "flink_version": overview.get("flink-version"),
        "tablet_volume": TABLET_VOLUME,
        "replication_factor": 1,
        "baseline_rows": baseline,
        "recovered_rows": recovered,
        "down_query_exit_code": fault.returncode,
        "down_query_diagnostic_observed": True,
        "same_container_and_volume": True,
        "elapsed_seconds": round(time.monotonic() - started, 2),
        "limits": [
            "Single TabletServer, single replica and one Docker host.",
            "Same-volume process restart only; no disk/host loss, HA or replication guarantee tested.",
            "No Flink checkpoint was created or restored.",
            "SQL request failure says nothing about the durability of an unacknowledged write.",
        ],
    })
    print("PASS: TabletServer stop/restart request boundary and full-row recovery observed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", required=True, type=Path,
                        help="new, dedicated host directory for run evidence")
    parser.add_argument("--rest-url", default=os.getenv(
        "FLINK_REST_URL", "http://127.0.0.1:" + os.getenv("FLINK_UI_PORT", "18086")))
    args = parser.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=True)
    if any(args.evidence.iterdir()):
        parser.error("evidence directory must be empty; preserve existing results and choose a new path")
    started = time.monotonic()
    try:
        run()
    except Exception as error:
        save("failure.json", {"error": str(error), "elapsed_seconds": round(time.monotonic() - started, 2)})
        raise
    finally:
        for name, argv, timeout in (
            ("containers-final-logs", COMPOSE + ["logs", "--no-color"], 60),
            ("containers-final-status", COMPOSE + ["ps", "-a", "--format", "json"], 30),
            ("containers-resource-snapshot", ["docker", "stats", "--no-stream", "--format", "{{json .}}"], 30),
        ):
            try:
                result = subprocess.run(argv, capture_output=True, text=True, timeout=timeout,
                                        check=False)
                save_text(name + ".log", result.stdout + result.stderr)
            except (OSError, subprocess.SubprocessError) as error:
                save_text(name + ".error.txt", str(error) + "\n")
