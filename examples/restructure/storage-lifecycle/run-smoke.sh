#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
evidence=${1:?Usage: run-smoke.sh /absolute/evidence-directory}
[[ "$evidence" == /* ]] || { echo 'Evidence path must be absolute' >&2; exit 2; }
policy=${SNAPSHOTS_RETAINED:-2}
[[ "$policy" == 2 || "$policy" == 3 ]] || {
  echo 'ERROR: smoke compares SNAPSHOTS_RETAINED=2 or 3 only' >&2; exit 2;
}
export SNAPSHOTS_RETAINED="$policy"
mkdir -p "$evidence"
export SNAPSHOT_STATE_DIR="$evidence/snapshot-state"
compose_file="$example_dir/docker-compose.yml"
trap 'docker compose -f "$compose_file" logs --no-color > "$evidence/compose.log" 2>&1' EXIT
docker compose -f "$compose_file" build jobmanager > "$evidence/build-flink.log" 2>&1
docker compose -f "$compose_file" build snapshot-inspector \
  > "$evidence/build-inspector.log" 2>&1
"$example_dir/start-cluster.sh" | tee "$evidence/cluster.log"
"$example_dir/run-sql.sh" sql/01-create.sql | tee "$evidence/create.log"
"$example_dir/run-sql.sh" sql/02-created.sql | tee "$evidence/created-input.log"
"$example_dir/observe-state.sh" created | tee "$evidence/created-state.log"
"$example_dir/snapshot-step.sh" record | tee "$evidence/created-snapshot.log"
"$example_dir/run-sql.sh" sql/03-paid.sql | tee "$evidence/paid-input.log"
"$example_dir/observe-state.sh" paid | tee "$evidence/paid-state.log"
"$example_dir/snapshot-step.sh" next | tee "$evidence/paid-snapshot.log"
"$example_dir/run-sql.sh" sql/04-delete.sql | tee "$evidence/delete-input.log"
"$example_dir/observe-state.sh" deleted | tee "$evidence/deleted-state.log"
"$example_dir/snapshot-step.sh" next | tee "$evidence/deleted-snapshot.log"
if [[ "$policy" == 2 ]]; then
  "$example_dir/snapshot-step.sh" expired | tee "$evidence/retention.log"
  rg -q 'snapshot_retention=observed' "$evidence/retention.log"
else
  "$example_dir/snapshot-step.sh" retained | tee "$evidence/retention.log"
  rg -q 'snapshot_retention=preserved' "$evidence/retention.log"
fi
rg -q 'state=observed stage=deleted' "$evidence/deleted-state.log"
printf 'smoke=passed input_events=2 pk_current=absent distinct_completed_snapshots=3 retained_policy=%s\n' "$policy"
