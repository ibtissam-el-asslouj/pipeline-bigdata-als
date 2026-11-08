#!/usr/bin/env bash
# Depose les donnees de reference dans HDFS : dossiers du projet + ratings.csv + movies.csv.
# Les CSV sont copies depuis data/ml-25m (telecharge par scripts/download_data.sh).
set -euo pipefail
docker exec namenode hdfs dfs -mkdir -p /data/raw /data/ref /data/ml /data/indicators /checkpoints
for f in ratings.csv movies.csv; do
  docker cp "data/ml-25m/$f" namenode:/tmp/"$f"
  docker exec namenode hdfs dfs -put -f "/tmp/$f" "/data/ref/$f"
  docker exec namenode hdfs dfs -rm "/tmp/$f"
done
docker exec namenode hdfs dfs -ls /data/ref
