#!/usr/bin/env bash
# Lance le job Kafka -> HDFS (voie froide). Options : --once pour traiter l'existant puis s'arrêter.
set -euo pipefail
cd "$(dirname "$0")/.."
PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1" CORES=2 \
  scripts/spark_submit.sh streaming/kafka_to_hdfs.py "$@"
