#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/../../common/deadline.sh"
run_with_timeout 30 docker compose -f "$example_dir/docker-compose.yml" stop rustfs
echo 'storage=stopped; run fresh-reader.sh before the failure probe'
