#!/usr/bin/env python3
"""Read-only Flink REST waiter for one tiering job state."""
import argparse
import json
import time
import urllib.error
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("job_id")
parser.add_argument("state", choices=("RUNNING", "CANCELED", "FAILED"))
parser.add_argument("--timeout", type=int, default=180)
parser.add_argument("--rest-url", default="http://127.0.0.1:18084")
args = parser.parse_args()
if args.timeout < 1:
    parser.error("--timeout must be positive")

deadline = time.monotonic() + args.timeout
last = None
while time.monotonic() < deadline:
    request = urllib.request.Request(args.rest_url + "/jobs/" + args.job_id)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            last = json.load(response)
    except (OSError, ValueError, urllib.error.URLError):
        last = None
    if last and last.get("state") == args.state:
        print(json.dumps(last, indent=2))
        raise SystemExit(0)
    if last and last.get("state") in ("FAILED", "CANCELED") and last.get("state") != args.state:
        raise SystemExit("Tiering job reached unexpected state: " + last["state"])
    time.sleep(2)
raise SystemExit(
    f"Timed out after {args.timeout}s waiting for {args.job_id}={args.state}; last={last}"
)
