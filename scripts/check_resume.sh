#!/usr/bin/env bash
# Test de reprise (exigé par la fiche) : arrêt du job de prédiction, nouvelles notes, relance, vérification.
# Prérequis : run_predict.sh a déjà tourné une fois (checkpoint existant). Sortie : docs/captures/resume_check.txt
#   scripts/check_resume.sh 200 --model linear --version v1
set -uo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
U="${POSTGRES_USER:-postgres}"; N="${1:-200}"; shift || true
sql(){ docker exec postgres psql -U "$U" -d serving -tA -c "$1"; }
{
echo "### Test de reprise $(date)"
echo "1) Arrêt du job de prédiction"
docker exec -u root spark-master bash -c "ps -ef | grep '[p]redict_stream.py' | awk '{print \$2}' | xargs -r kill -TERM"
sleep 8
B=$(sql "SELECT COUNT(*) FROM predictions"); echo "   lignes en base avant : $B"
echo "2) Rejeu de $N notes pendant que le job est arrêté"
SKIP=$(docker exec postgres psql -U "$U" -d movielens -tA -c "SELECT COUNT(*) FROM ratings WHERE user_id > 0")
python3 ingestion/replay.py --skip "$SKIP" --limit "$N" --batch-size 100 --sleep 0.2 >/dev/null
sleep 5; echo "   (le job est arrêté : lignes en base = $(sql 'SELECT COUNT(*) FROM predictions'))"
echo "3) Relance du job (même checkpoint)"
nohup scripts/run_predict.sh "$@" > /tmp/predict_resume.log 2>&1 &
for i in $(seq 1 36); do A=$(sql "SELECT COUNT(*) FROM predictions"); [ $((A-B)) -ge "$N" ] && break; sleep 5; done
echo "4) Résultat : lignes en base après = $A (attendu : $B + $N = $((B+N)))"
D=$(sql "SELECT COUNT(*) - COUNT(DISTINCT (user_id, movie_id, rating_ts)) FROM predictions"); echo "   doublons : $D"
[ "$A" -eq $((B+N)) ] && [ "$D" -eq 0 ] && echo "   => REPRISE OK : aucune note perdue, aucun doublon" || echo "   => À VÉRIFIER (voir /tmp/predict_resume.log)"
} 2>&1 | tee docs/captures/resume_check.txt
