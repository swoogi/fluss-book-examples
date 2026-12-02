#!/usr/bin/env bash
set -euo pipefail
example_dir=$(cd "$(dirname "$0")" && pwd)
docker compose -f "$example_dir/docker-compose.yml" exec -T jobmanager \
  timeout 60s /opt/flink/bin/flink run -d -p 1 \
  -Dpipeline.name=fluss-book-lakehouse-union-tiering \
  /opt/flink/opt/fluss-flink-tiering-1.0.0.jar \
  --fluss.bootstrap.servers coordinator-server:9123 \
  --datalake.format paimon --datalake.paimon.metastore filesystem \
  --datalake.paimon.warehouse file:///warehouse/paimon
