#!/usr/bin/env bash
# Copie les indicateurs batch de HDFS vers PostgreSQL (indicators.py doit avoir tourné avant).
set -euo pipefail
cd "$(dirname "$0")/.."
PACKAGES="org.postgresql:postgresql:42.7.3" CORES=1 scripts/spark_submit.sh batch/export_indicators.py
