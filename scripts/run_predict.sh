#!/usr/bin/env bash
# Lance le job de prédiction en streaming (Kafka -> modèle -> PostgreSQL). Reste au premier plan : Ctrl+C pour arrêter.
#   scripts/run_predict.sh --model linear --version v1       (ou --model als --version tuned)
set -euo pipefail
cd "$(dirname "$0")/.."
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3" \
CORES="${CORES:-1}" EXEC_MEM="${EXEC_MEM:-700m}" \
  scripts/spark_submit.sh streaming/predict_stream.py "$@"
