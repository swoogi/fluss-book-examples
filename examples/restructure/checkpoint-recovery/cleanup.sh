#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
docker compose -f "$example_dir/docker-compose.yml" down --volumes --remove-orphans
