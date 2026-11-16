#!/usr/bin/env bash
# Délai observé : predicted_at - kafka_ts (secondes). À copier dans la section « délai observé » du rapport.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
docker exec postgres psql -U "${POSTGRES_USER:-postgres}" -d serving -c "
SELECT COUNT(*) AS predictions,
       ROUND(AVG(EXTRACT(EPOCH FROM (predicted_at - kafka_ts)))::numeric, 2) AS delai_moyen_s,
       ROUND((percentile_cont(0.5)  WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (predicted_at - kafka_ts))))::numeric, 2) AS mediane_s,
       ROUND((percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (predicted_at - kafka_ts))))::numeric, 2) AS p95_s,
       ROUND(MAX(EXTRACT(EPOCH FROM (predicted_at - kafka_ts)))::numeric, 2) AS max_s
FROM predictions;"
