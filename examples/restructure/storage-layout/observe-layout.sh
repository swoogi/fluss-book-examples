#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
mode=${1:-rows}
[[ "$mode" == rows || "$mode" == metadata ]] || {
  echo 'Usage: observe-layout.sh [metadata|rows]' >&2; exit 2;
}
# Creates only a disposable reader process; never writes table data or injects failures.
docker compose -f "$example_dir/docker-compose.yml" run --rm --no-deps -T \
  --entrypoint timeout bucket-inspector --kill-after=5s 90s \
  java -cp /opt/fluss/client.jar:/opt/fluss/slf4j-nop.jar:/opt/fluss/classes \
  BucketLayoutInspector "$mode"
