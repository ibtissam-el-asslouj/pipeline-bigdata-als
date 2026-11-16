# Guide de la semaine 4 – De A à Z

**Jalon (fiche) :** démonstration complète, du producteur à la visualisation.
**À montrer :** des notes insérées en direct → prédites par le modèle → stockées en base → visibles dans un tableau de bord. Et, pour le rapport : checkpoints, écritures en base, actualisation, **délai observé**, **reprise vérifiée**.

```
replay.py → PostgreSQL → Debezium → Kafka ─┬─► Spark (archive)    → HDFS Parquet         [voie froide, semaine 2]
                                           └─► Spark (prédiction) → PostgreSQL "serving" → Tableau de bord   [voie chaude, semaine 4]
                                                 (modèle chargé au démarrage)
```

## Qui fait quoi (4 blocs, aucun ordre de push obligatoire)

| Étudiant | Bloc | Fichiers qu'il est seul à modifier |
|---|---|---|
| 1 | Inférence en streaming | `streaming/predict_stream.py` |
| 2 | Base de restitution | `restitution/init_serving.sql`, `streaming/serving_sink.py`, `batch/export_indicators.py`, `scripts/init_serving.sh`, `scripts/run_export_indicators.sh` |
| 3 | Tableau de bord | `dashboard/app.py`, `dashboard/Dockerfile`, `dashboard/requirements.txt`, `infra/docker-compose.dashboard.yml` |
| 4 | Intégration, reprise, délai | `scripts/run_predict.sh`, `scripts/run_streaming.sh`, `scripts/demo_week4.sh`, `scripts/check_resume.sh`, `scripts/measure_latency.sh`, `docs/GUIDE_SEMAINE4.md`, `README.md` |

**Contrat commun :** base `serving` dans le conteneur `postgres` ; table `predictions` (clé unique `user_id, movie_id, rating_ts`) ; interface `write_predictions(df, batch_id)` ; checkpoint `/checkpoints/predictions` ; tableau de bord sur le port 8501.

---

## A. Mise en place (tous)

**A1. Récupérer le travail et le zip**
```bash
cd ~/pipeline-bigdata-als
git checkout main && git pull
# décompresser le zip de la semaine 4 dans ce dossier (restitution/, streaming/, batch/, dashboard/, infra/, scripts/, docs/ s'ajoutent)
chmod +x scripts/*.sh
git checkout -b semaine-4-prenom
```

**A2. Choisir le modèle final (avec le groupe)**
Ouvre `docs/resultats_ml.md` : prends le modèle au meilleur RMSE.
- Régression : `--model linear` (ou `gbt`) `--version v1`. **Recommandé** : le plus simple à faire tourner en streaming.
- ALS : `--model als --version tuned`.
Vérifie qu'il existe : `docker exec namenode hdfs dfs -ls /models/linear` (adapter).

**A3. Donner assez de mémoire au master Spark** (deux jobs en streaming tournent en même temps, chacun avec son driver dans le conteneur `spark-master`)
```bash
grep -n "mem_limit" infra/docker-compose.yml
sed -i 's/mem_limit: 1536m   # 768m.*/mem_limit: 3g   # deux drivers en client mode (archive + prédiction)/' infra/docker-compose.yml
grep -n "mem_limit" infra/docker-compose.yml       # le master doit afficher 3g
docker compose -f infra/docker-compose.yml up -d spark-master
sleep 10 && docker restart spark-worker1 spark-worker2
```
Ferme aussi les conteneurs inutiles (OpenMetadata, MySQL, etc.).

**A4. Tout démarrer et vérifier**
```bash
scripts/up.sh
docker ps --format 'table {{.Names}}\t{{.Status}}' | grep -E "spark|namenode|datanode|kafka|connect|postgres"
curl -s localhost:8083/connectors/ratings-connector/status      # connecteur RUNNING
```
Spark http://localhost:8080 : 2 workers ALIVE.

---

## B. Base de restitution (bloc 2)

**B1. Créer la base et les tables**
```bash
scripts/init_serving.sh
```
Tu dois voir les tables `predictions`, `predictions_in`, `indicators`.
*Comment ça marche :* Spark écrit dans `predictions_in` ; un déclencheur SQL recopie chaque ligne dans `predictions` avec `ON CONFLICT DO NOTHING`. Une reprise ne crée donc aucun doublon.

**B2. Calculer puis exporter les indicateurs batch**
```bash
scripts/spark_submit.sh batch/indicators.py --min-ratings 5       # s'ils ne sont pas déjà dans HDFS
scripts/run_export_indicators.sh
docker exec postgres psql -U postgres -d serving -c "SELECT indicator, COUNT(*) FROM indicators GROUP BY 1"
```
Résultat : lignes `global`, `distribution_notes`, `notes_par_mois`, `top_films`.

## C. Tableau de bord (bloc 3)

**C1. Le construire et le lancer**
```bash
docker compose -f infra/docker-compose.dashboard.yml up -d --build
```
Ouvre http://localhost:8501. Tant qu'aucune prédiction n'existe, il affiche « En attente de données » : c'est normal. Les indicateurs batch apparaissent déjà (B2).
Pour développer sans attendre les autres : insère de fausses lignes dans `predictions_in` avec `psql`.

## D. Les jobs en streaming (blocs 1 et 4)

Les 2 workers ont 4 cœurs au total : **chaque job en prend 1** (`CORES=1`).

**D1. Terminal A : l'archivage HDFS (déjà vu en semaine 2)**
```bash
cd ~/pipeline-bigdata-als
CORES=1 scripts/run_streaming.sh
```
**D2. Terminal B : la prédiction**
```bash
cd ~/pipeline-bigdata-als
scripts/run_predict.sh --model linear --version v1
```
Le modèle est chargé **une fois** au démarrage. Par défaut, le job ne traite que les **nouveaux** événements (`--start latest`) ; `--start earliest` rejoue tout l'historique Kafka au premier démarrage.
Attends les lignes `[batch N] X prédictions envoyées à PostgreSQL` (une fois des notes insérées).

**D3. Terminal C : le producteur**
```bash
cd ~/pipeline-bigdata-als
SKIP=$(docker exec postgres psql -U postgres -d movielens -tA -c "SELECT COUNT(*) FROM ratings WHERE user_id > 0")
python3 ingestion/replay.py --skip $SKIP --limit 500 --batch-size 100 --sleep 1
```

**D4. Vérifier**
```bash
docker exec postgres psql -U postgres -d serving -c "SELECT COUNT(*) FROM predictions"
docker exec postgres psql -U postgres -d serving -c "SELECT user_id, movie_id, rating, ROUND(prediction::numeric,2) FROM predictions ORDER BY predicted_at DESC LIMIT 5"
```
Et regarde http://localhost:8501 : les compteurs montent toutes les 5 secondes.

## E. La démonstration (capture pour le rapport)
Avec D1 et D2 qui tournent :
```bash
scripts/demo_week4.sh 300
```
Il affiche sur un seul écran : messages Kafka et lignes en base avant/après, délai observé, dernières prédictions. Capture-le (`Win + Maj + S`), puis capture le tableau de bord en même temps.

## F. Le délai observé (exigé par la fiche)
```bash
scripts/measure_latency.sh
```
Donne le délai moyen, la médiane, le 95e percentile et le maximum de `predicted_at − kafka_ts`. Le déclencheur est de 5 secondes : attends un délai de l'ordre de quelques secondes. Note les valeurs : elles vont dans « délai observé » du rapport.

## G. La vérification de reprise (exigée par la fiche)
```bash
scripts/check_resume.sh 200 --model linear --version v1
```
Le script : arrête le job de prédiction, rejoue 200 notes pendant l'arrêt, relance le job (même checkpoint), puis compare. Résultat attendu : `lignes après = avant + 200`, `doublons : 0`, `REPRISE OK`. La sortie est dans `docs/captures/resume_check.txt` : c'est ta preuve.
(Si tu l'as lancé depuis le terminal B, relance d'abord le job `run_predict.sh` une fois pour avoir un checkpoint.)

## H. Captures et preuves à garder
1. Tableau de bord avec des prédictions qui arrivent
2. `demo_week4.sh` (flux complet)
3. `measure_latency.sh` (délai observé)
4. `docs/captures/resume_check.txt` (reprise)
5. `docker exec namenode hdfs dfs -ls /checkpoints` (le dossier `predictions` existe)
6. Spark http://localhost:8080 avec le job `predict_stream` en cours

## I. Git (chacun ses fichiers)
```bash
# Étudiant 1
git add streaming/predict_stream.py
# Étudiant 2
git add restitution/ streaming/serving_sink.py batch/export_indicators.py scripts/init_serving.sh scripts/run_export_indicators.sh
# Étudiant 3
git add dashboard/ infra/docker-compose.dashboard.yml
# Étudiant 4
git add scripts/run_predict.sh scripts/run_streaming.sh scripts/demo_week4.sh scripts/check_resume.sh scripts/measure_latency.sh docs/GUIDE_SEMAINE4.md docs/captures README.md
git status                        # que VOS fichiers ; ni data/, ni .env
git commit -m "Semaine 4 : <votre bloc>"
git pull --rebase origin main
git push -u origin semaine-4-prenom
```
Puis une Pull Request chacun. Ordre de fusion libre. `infra/docker-compose.yml` (mémoire du master) : seul l'étudiant 4 le modifie.

## J. Section du rapport « Streaming et restitution »
- **Inférence** : modèle choisi et pourquoi ; chargé au démarrage ; repli sur la moyenne pour un utilisateur ou un film inconnu ; prédictions bornées entre 0,5 et 5.
- **Checkpoints** : `/checkpoints/predictions` (offsets Kafka déjà traités).
- **Écritures en base** : table `predictions`, clé unique, déclencheur `ON CONFLICT DO NOTHING` (idempotent).
- **Actualisation** : micro-lots de 5 s ; tableau de bord rafraîchi toutes les 5 s.
- **Délai observé** : les valeurs de `measure_latency.sh`.
- **Vérification d'une reprise** : le résultat de `check_resume.sh`.
- **Limites** : échantillon rejoué, un seul nœud PostgreSQL, ALS sans variables supplémentaires.

## K. Dépannage
| Problème | Solution |
|---|---|
| `predict_stream` reste en attente (WAITING) | plus de cœurs libres : `CORES=1` pour chaque job, arrêter les jobs batch en cours |
| Conteneur `spark-master` tué | appliquer A3 (3 Go) et fermer les autres conteneurs |
| `ClassNotFoundException: org.postgresql.Driver` | lancer via `scripts/run_predict.sh` (il ajoute le pilote) et vérifier l'accès internet |
| `database "serving" does not exist` | `scripts/init_serving.sh` |
| `Path does not exist: /models/...` | le modèle choisi n'existe pas : vérifier `--model` et `--version` |
| Le tableau de bord reste vide | `docker logs dashboard` ; vérifier `SELECT COUNT(*) FROM predictions` |
| Doublons après reprise | la base doit avoir été créée par `init_serving.sh` (déclencheur) |
| Délai énorme | le job a rejoué l'historique (`--start earliest`) : relancer avec `latest` sur un checkpoint neuf |
