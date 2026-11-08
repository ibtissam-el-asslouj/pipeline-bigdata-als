#!/usr/bin/env bash
# Soumet un job Python au cluster Spark (spark://spark-master:7077), jamais en local[*].
# Les chemins relatifs (ex: batch/indicators.py) sont convertis en /workspace/... dans le conteneur.
#
# Variables utiles :
#   DRIVER_MEM=900m EXEC_MEM=700m scripts/spark_submit.sh batch/indicators.py
#   WITH_KAFKA=1 scripts/spark_submit.sh streaming/archive_ratings.py   # ajoute le connecteur Kafka
set -euo pipefail

DRIVER_MEM="${DRIVER_MEM:-1g}"
EXEC_MEM="${EXEC_MEM:-1g}"
EXTRA=()
if [[ "${WITH_KAFKA:-0}" == "1" ]]; then
  EXTRA+=(--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1)
  # le cache Ivy par defaut n'est pas accessible en ecriture dans le conteneur
  EXTRA+=(--conf spark.jars.ivy=/tmp/ivy)
fi

# seul le premier argument (le script) est converti ; les arguments du job restent tels quels
if [[ $# -eq 0 ]]; then
  echo "Usage : scripts/spark_submit.sh <script.py> [arguments du script]"
  exit 1
fi
script="$1"; shift
case "$script" in
  /*) args=("$script") ;;
  *)  args=("/workspace/$script") ;;
esac
args+=("$@")

docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf "spark.driver.memory=${DRIVER_MEM}" \
  --conf "spark.executor.memory=${EXEC_MEM}" \
  "${EXTRA[@]}" "${args[@]}"
