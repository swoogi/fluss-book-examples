#!/usr/bin/env python3
"""Read-only Flink overview waiter."""
import argparse
import json
import time
import urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("--timeout", type=int, default=90)
parser.add_argument("--rest-url", default="http://127.0.0.1:18084")
args = parser.parse_args()
if args.timeout < 1:
    parser.error("--timeout must be positive")
deadline = time.monotonic() + args.timeout
last = None
while time.monotonic() < deadline:
    try:
        with urllib.request.urlopen(args.rest_url + "/overview", timeout=10) as response:
            last = json.load(response)
    except (OSError, ValueError):
        last = None
    if last and last.get("taskmanagers", 0) > 0:
        print(json.dumps(last, indent=2))
        raise SystemExit(0)
    time.sleep(2)
raise SystemExit(f"Timed out after {args.timeout}s waiting for a TaskManager; last={last}")
