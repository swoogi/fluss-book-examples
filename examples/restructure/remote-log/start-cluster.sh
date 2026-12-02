#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
enforce_script_deadline 180 "$example_dir/start-cluster.sh" "$@"
docker compose -f "$example_dir/docker-compose.yml" up -d --no-build
python3 "$example_dir/probe.py" ready
