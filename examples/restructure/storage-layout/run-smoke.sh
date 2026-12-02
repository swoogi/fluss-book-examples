#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
evidence=${1:?Usage: run-smoke.sh /absolute/evidence-directory}
[[ "$evidence" == /* ]] || { echo 'Evidence path must be absolute' >&2; exit 2; }
mkdir -p "$evidence"
compose_file="$example_dir/docker-compose.yml"
trap 'docker compose -f "$compose_file" logs --no-color > "$evidence/compose.log" 2>&1' EXIT
# An integration run creates servers/table/input. Start from empty example volumes.
docker compose -f "$compose_file" build jobmanager > "$evidence/build-flink.log" 2>&1
docker compose -f "$compose_file" build bucket-inspector \
  > "$evidence/build-inspector.log" 2>&1
"$example_dir/start-cluster.sh" | tee "$evidence/cluster.log"
"$example_dir/run-sql.sh" sql/01-create.sql | tee "$evidence/create.log"
"$example_dir/observe-layout.sh" metadata | tee "$evidence/metadata-empty.log"
"$example_dir/run-sql.sh" sql/observe-metadata.sql | tee "$evidence/metadata.sql.log"
"$example_dir/run-sql.sh" sql/02-load-fixed-keys.sql | tee "$evidence/load.log"
"$example_dir/observe-layout.sh" rows | tee "$evidence/layout.log"
"$example_dir/observe-assignment.sh" | tee "$evidence/assignment.log"
"$example_dir/run-sql.sh" sql/observe-full-rows.sql | tee "$evidence/full-rows.log"
"$example_dir/run-sql.sh" sql/observe-projection.sql | tee "$evidence/projection.log"
rg -q 'layout=observed rows=16' "$evidence/layout.log"
rg -q '16 rows in set' "$evidence/full-rows.log"
rg -q '8 rows in set' "$evidence/projection.log"
echo 'smoke=passed layout_rows=16 projected_rows=8'
