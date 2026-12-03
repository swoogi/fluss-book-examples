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
while (remaining := deadline - time.monotonic()) > 0:
    try:
        with urllib.request.urlopen(args.rest_url + "/overview", timeout=min(5, remaining)) as response:
            last = json.load(response)
    except (OSError, ValueError):
        last = None
    count = last.get("taskmanagers") if isinstance(last, dict) else None
    if type(count) is int and count >= 1 and time.monotonic() < deadline:
        print(json.dumps(last, indent=2))
        raise SystemExit(0)
    time.sleep(min(2, max(0, deadline - time.monotonic())))
raise SystemExit(f"Timed out after {args.timeout}s waiting for a TaskManager; last={last}")
