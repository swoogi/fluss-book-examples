#!/usr/bin/env python3
"""Read one stable Paimon snapshot and the Fluss offset sidecar it references."""
import json
import subprocess
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml")]
SNAPSHOT_DIR = "/warehouse/paimon/commerce.db/orders_latest/snapshot"


def in_jobmanager(*args):
    return subprocess.run(
        COMPOSE + ["exec", "-T", "jobmanager", *args],
        check=True,
        capture_output=True,
        text=True,
        timeout=20,
    ).stdout.strip()


latest_path = SNAPSHOT_DIR + "/LATEST"
first_id = in_jobmanager("cat", latest_path)
snapshot = json.loads(in_jobmanager("cat", SNAPSHOT_DIR + "/snapshot-" + first_id))
uri = snapshot.get("properties", {}).get("fluss-offsets")
if not uri:
    raise SystemExit("Snapshot has no fluss-offsets property.")
parsed = urllib.parse.urlparse(uri)
if parsed.scheme != "file":
    raise SystemExit("Expected a local file URI; got " + uri)
offset_path = parsed.path
if not offset_path.startswith("/remote-data/"):
    raise SystemExit("Offset sidecar is outside the shared /remote-data path: " + uri)
offsets = json.loads(in_jobmanager("cat", offset_path))
second_id = in_jobmanager("cat", latest_path)
if first_id != second_id:
    raise SystemExit("Snapshot advanced during observation; retry after writes/tiering stop.")
print(json.dumps({
    "snapshot_id": snapshot.get("id"),
    "snapshot_path": SNAPSHOT_DIR + "/snapshot-" + first_id,
    "snapshot": snapshot,
    "offset_uri": uri,
    "offset_path_as_seen_by_jobmanager": offset_path,
    "offset_file": offsets,
}, indent=2))
