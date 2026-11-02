#!/usr/bin/env bash
# Crée l'arborescence HDFS et y dépose les données de référence MovieLens.
set -euo pipefail
cd "$(dirname "$0")/.."
docker exec namenode hdfs dfs -mkdir -p /data/raw /data/ref /data/indicators /checkpoints
if [ -d data/ml-25m ]; then
  for f in movies.csv ratings.csv; do
    docker cp "data/ml-25m/$f" "namenode:/tmp/$f"
    docker exec namenode hdfs dfs -put -f "/tmp/$f" /data/ref/
    docker exec namenode rm -f "/tmp/$f"
  done
else
  echo "data/ml-25m absent : lancer d'abord scripts/download_data.sh"
fi
docker exec namenode hdfs dfs -ls -h /data/ref
