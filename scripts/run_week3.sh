#!/usr/bin/env bash
# Intégration de la semaine 3 : enchaîne tout dans l'ordre. SAMPLE=10 pour tester sur 10 % des utilisateurs.
set -euo pipefail
cd "$(dirname "$0")/.."
S="scripts/spark_submit.sh"
$S batch/ml/prepare_data.py --sample-pct "${SAMPLE:-100}"
$S batch/ml/baseline.py
$S batch/ml/train_als.py --version v1
$S batch/ml/tune_als.py ${SMALL:+--small}
$S batch/ml/train_regression.py --model linear
$S batch/ml/train_regression.py --model gbt --fit-frac "${GBT_FRAC:-0.3}"
$S batch/ml/compare_models.py
$S batch/ml/compute_r2.py
$S batch/ml/check_model_load.py --als-version tuned
