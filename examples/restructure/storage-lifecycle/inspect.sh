#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 100 "$example_dir/inspect.sh" "$@"
docker compose -f "$example_dir/docker-compose.yml" run --rm --no-deps -T \
  --entrypoint timeout snapshot-inspector --kill-after=5s 90s \
  java -cp /opt/fluss/client.jar:/opt/fluss/slf4j-nop.jar:/opt/fluss/classes \
  SnapshotInspector "$@"
