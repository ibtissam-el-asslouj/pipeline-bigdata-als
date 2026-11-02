#!/usr/bin/env bash
# Vérifications du jalon semaine 1 ; sortie sauvegardée dans docs/captures/week1_checks.txt (preuves).
set -uo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
U="${POSTGRES_USER:-postgres}"; D="${POSTGRES_DB:-movielens}"
{
echo "### $(date) - docker compose ps"
docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}'
echo; echo "### HDFS : datanodes vivants"
docker exec namenode hdfs dfsadmin -report | grep -E "Live datanodes|^Name:|Configured Capacity"
echo; echo "### HDFS : réplication (fsck)"
echo "test replication hdfs" > /tmp/test.txt
docker cp /tmp/test.txt namenode:/tmp/test.txt
docker exec namenode hdfs dfs -mkdir -p /data/raw /data/ref /checkpoints
docker exec namenode hdfs dfs -put -f /tmp/test.txt /data/ref/
docker exec namenode hdfs fsck /data/ref/test.txt -files -blocks -locations
echo; echo "### Spark : job soumis au cluster"
scripts/spark_submit.sh batch/test_spark_hdfs.py 2>&1 | grep -E "Nombre de lignes|ERROR|Exception"
echo; echo "### Debezium : statut"
curl -s http://localhost:8083/connectors/ratings-connector/status; echo
echo; echo "### Note de test (user_id=0) -> PostgreSQL -> Kafka"
docker exec postgres psql -U "$U" -d "$D" -c "INSERT INTO ratings (user_id, movie_id, rating, rating_ts) VALUES (0, 0, 5.0, 1735862400);"
sleep 5
docker exec kafka kafka-console-consumer --bootstrap-server kafka:9092 \
  --topic movielens.public.ratings --from-beginning --max-messages 1 --timeout-ms 15000 2>&1 | tail -n 3
} 2>&1 | tee docs/captures/week1_checks.txt
