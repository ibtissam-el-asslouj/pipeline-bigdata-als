#!/usr/bin/env bash
# Enregistre le connecteur Debezium (injecte les identifiants du .env) puis affiche son statut.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
U="${POSTGRES_USER:-postgres}"; P="${POSTGRES_PASSWORD:-postgres}"; D="${POSTGRES_DB:-movielens}"
echo "Attente de Kafka Connect..."
until curl -sf http://localhost:8083/connectors >/dev/null; do sleep 3; done
sed -e "s/__POSTGRES_USER__/$U/" -e "s/__POSTGRES_PASSWORD__/$P/" -e "s/__POSTGRES_DB__/$D/" \
    ingestion/connectors/ratings-connector.json \
  | curl -s -X POST -H "Content-Type: application/json" --data @- http://localhost:8083/connectors || true
echo; sleep 5
curl -s http://localhost:8083/connectors/ratings-connector/status
echo
