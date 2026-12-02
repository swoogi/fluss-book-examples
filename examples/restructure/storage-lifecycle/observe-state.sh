#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
stage=${1:?Usage: observe-state.sh created|paid|deleted}
case "$stage" in created|paid|deleted) ;; *) exit 2 ;; esac
"$example_dir/run-sql.sh" sql/observe.sql
"$example_dir/inspect.sh" state "$stage"
