#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
run_with_timeout 40 docker compose -f "$example_dir/docker-compose.yml" \
  run --rm --no-deps -T --entrypoint timeout sql-client --kill-after=5s 30s \
  java -cp '/opt/flink/lib/*:/opt/probe' LogMetadata
