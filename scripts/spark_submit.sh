#!/usr/bin/env bash
# Soumet un job au cluster Spark (jamais en local[*]).
# Usage : scripts/spark_submit.sh <chemin/relatif/script.py> [args...]
#   PACKAGES=... paquets Maven ; CORES=2 coeurs utilisés ; EXEC_MEM=900m / DRIVER_MEM=700m pour les gros jobs ML.
set -euo pipefail
SCRIPT="$1"; shift
docker exec -u root spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --driver-memory "${DRIVER_MEM:-512m}" --executor-memory "${EXEC_MEM:-512m}" \
  --total-executor-cores "${CORES:-2}" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.hadoop.dfs.replication=2 \
  ${PACKAGES:+--packages "$PACKAGES"} \
  "/workspace/$SCRIPT" "$@"
