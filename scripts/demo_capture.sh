#!/usr/bin/env bash
# Démo compacte pour une capture d'écran : PostgreSQL -> Kafka -> Spark Streaming -> HDFS -> indicateurs
set -uo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
U="${POSTGRES_USER:-postgres}"; D="${POSTGRES_DB:-movielens}"; N="${1:-500}"
kc(){ docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server kafka:9092 --topic movielens.public.ratings | cut -d: -f3; }

clear
echo "===== DEMO SEMAINE 2 : Kafka -> Spark -> HDFS -> analyse batch ($(date '+%d/%m/%Y %H:%M')) ====="
A=$(kc); echo "[1] Messages Kafka avant          : $A"
SKIP=$(docker exec postgres psql -U "$U" -d "$D" -t -A -c "SELECT COUNT(*) FROM ratings WHERE user_id > 0")
python3 ingestion/replay.py --skip "$SKIP" --limit "$N" --batch-size 250 --sleep 0.3 >/dev/null
sleep 5
B=$(kc); echo "[2] Producteur : $N notes -> PostgreSQL -> Debezium -> Kafka"
echo "    Messages Kafka après          : $B (+$((B-A)))"
echo "[3] Spark Structured Streaming (Kafka -> HDFS Parquet) :"
scripts/run_streaming.sh --once 2>&1 | grep -E "^\[batch" | sed 's/^/    /'
echo "[4] Archive HDFS (/data/raw/ratings) :"
docker exec namenode hdfs dfs -ls -R -h /data/raw/ratings | grep parquet | tail -n 3 | awk '{print "    "$5" "$6" "$8}'
echo "[5] Indicateurs batch (Spark SQL sur le cluster) :"
scripts/spark_submit.sh batch/indicators.py --min-ratings 5 2>&1 | grep -E '^(\+|\||===)' | head -n 6
