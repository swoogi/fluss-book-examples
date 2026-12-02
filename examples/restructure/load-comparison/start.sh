#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
"$example_dir/compose.sh" up -d --no-build zookeeper coordinator-server tablet-server
