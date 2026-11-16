#!/usr/bin/env bash
# Démonstration complète sur un seul écran (capture pour le rapport).
# Prérequis : tout est démarré, run_predict.sh tourne dans un autre terminal.
#   scripts/demo_week4.sh 300
set -uo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
U="${POSTGRES_USER:-postgres}"; N="${1:-300}"
sql(){ docker exec postgres psql -U "$U" -d serving -tA -c "$1"; }
kc(){ docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server kafka:9092 --topic movielens.public.ratings | cut -d: -f3; }

clear
echo "===== DEMO SEMAINE 4 : producteur -> Kafka -> prédiction -> PostgreSQL -> tableau de bord ($(date '+%d/%m/%Y %H:%M')) ====="
K0=$(kc); P0=$(sql "SELECT COUNT(*) FROM predictions"); echo "[1] Avant      : Kafka $K0 messages | $P0 prédictions en base"
SKIP=$(sql "SELECT 0" >/dev/null; docker exec postgres psql -U "$U" -d movielens -tA -c "SELECT COUNT(*) FROM ratings WHERE user_id > 0")
python3 ingestion/replay.py --skip "$SKIP" --limit "$N" --batch-size 100 --sleep 0.5 >/dev/null
echo "[2] Producteur : $N notes insérées dans PostgreSQL (Debezium -> Kafka)"
for i in $(seq 1 24); do P1=$(sql "SELECT COUNT(*) FROM predictions"); [ $((P1-P0)) -ge "$N" ] && break; sleep 5; done
echo "[3] Après      : Kafka $(kc) messages | $P1 prédictions en base (+$((P1-P0)))"
echo "[4] Délai observé (predicted_at - kafka_ts) :"
docker exec postgres psql -U "$U" -d serving -tA -F' | ' -c "SELECT 'moyen '||ROUND(AVG(EXTRACT(EPOCH FROM (predicted_at-kafka_ts)))::numeric,1)||' s', 'max '||ROUND(MAX(EXTRACT(EPOCH FROM (predicted_at-kafka_ts)))::numeric,1)||' s' FROM predictions" | sed 's/^/    /'
echo "[5] Dernières prédictions (note réelle vs prédite) :"
docker exec postgres psql -U "$U" -d serving -c "SELECT user_id, movie_id, rating AS reelle, ROUND(prediction::numeric,2) AS predite, model_version FROM predictions ORDER BY predicted_at DESC LIMIT 5"
echo "Tableau de bord : http://localhost:8501"
