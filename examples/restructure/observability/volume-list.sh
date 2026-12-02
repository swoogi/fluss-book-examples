#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
source "$example_dir/environment.sh"
docker volume ls --filter label=com.docker.compose.project=fluss-book-observability \
  --format '{{.Name}}'
