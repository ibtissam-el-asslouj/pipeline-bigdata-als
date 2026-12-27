# Pipeline Big Data de bout en bout — recommandation de films (ALS, MovieLens 25M)

Projet Big Data — Pr. El Ghali Btihal. Ce dépôt couvre les **semaines 1 à 4** :

| Semaine | Jalon | Où |
|---|---|---|
| 1 | Cluster opérationnel et événements publiés dans Kafka | `infra/`, `ingestion/`, `scripts/check_week1.sh` |
| 2 | Kafka → Spark Streaming → HDFS (Parquet) → analyse batch | `streaming/`, `batch/` |
| 3 | Préparation, split temporel, baselines, ALS + tuning, régression linéaire, GBT, RMSE/MAE/R² | `batch/ml/`, `docs/GUIDE_SEMAINE3.md`, `docs/resultats_ml.md` |
| 4 | Inférence streaming, base de restitution, dashboard, délai et reprise | `streaming/predict_stream.py`, `restitution/`, `dashboard/`, `docs/GUIDE_SEMAINE4.md` |

```
replay.py -> PostgreSQL -> Debezium -> Kafka ─┬─> Spark Structured Streaming -> HDFS (Parquet) -> Spark SQL (indicateurs)   [voie froide]
                                              └─> Spark Structured Streaming (modèle chargé) -> PostgreSQL "serving" -> Dashboard [voie chaude]
```

## Prérequis
Docker + Docker Compose v2, Python 3 (`pip install psycopg2-binary`), ~8 Go de RAM alloués à Docker.
Sous Windows : lancer toutes les commandes **dans WSL2** (Docker Desktop avec intégration WSL activée).

## Lancement pas à pas

```bash
cp .env.example .env                 # puis adapter si besoin
scripts/download_data.sh             # MovieLens 25M + vérif MD5 (non versionné)
scripts/up.sh                        # réseau bigdata-net + HDFS/Spark + PostgreSQL/Kafka/Debezium
scripts/init_hdfs.sh                 # dossiers HDFS + movies.csv / ratings.csv de référence
scripts/register_connector.sh        # attend Kafka Connect, enregistre Debezium -> "RUNNING"
scripts/check_week1.sh               # vérifications semaine 1 -> docs/captures/week1_checks.txt
```

Interfaces : Spark http://localhost:8080 · HDFS http://localhost:9870 · Kafka Connect http://localhost:8083

### Semaine 2
```bash
scripts/spark_submit.sh batch/explore_ml25m.py        # génère docs/exploration_donnees.md

# Terminal A : archivage Kafka -> HDFS (tourne en continu, checkpoint /checkpoints/ratings_raw)
scripts/run_streaming.sh
# Terminal B : rejeu de notes dans PostgreSQL (Debezium -> Kafka)
python3 ingestion/replay.py --limit 20000 --batch-size 500 --sleep 0.5

# Vérifier l'archive, puis les indicateurs
docker exec namenode hdfs dfs -ls -R /data/raw/ratings | head
scripts/spark_submit.sh batch/indicators.py --min-ratings 5
```
- `--once` sur `run_streaming.sh` : traite l'existant puis s'arrête (utile pour une démo).
- **Reprise** : arrêter le streaming (Ctrl+C), rejouer des notes, relancer `run_streaming.sh` : il repart des offsets du checkpoint, sans doublon ni perte.
- Rejeu interrompu : relancer avec `--skip <n>` (le script affiche la valeur à la fin).

### Semaine 3 (ML, échantillon 10 % vérifié)
```bash
scripts/spark_submit.sh batch/ml/prepare_data.py --sample-pct 10   # split temporel (03/07/2016)
scripts/spark_submit.sh batch/ml/baseline.py
scripts/spark_submit.sh batch/ml/train_als.py --rank 10 --reg 0.1 --iters 10 --version v1
scripts/spark_submit.sh batch/ml/tune_als.py --small
scripts/spark_submit.sh batch/ml/train_regression.py --model linear
EXEC_MEM=900m scripts/spark_submit.sh batch/ml/train_regression.py --model gbt --fit-frac 0.1
scripts/spark_submit.sh batch/ml/compare_models.py                  # -> docs/resultats_ml.md
scripts/spark_submit.sh batch/ml/compute_r2.py                      # -> R² sur le même test
scripts/spark_submit.sh batch/ml/check_model_load.py --als-version tuned
```
Même train/test pour tous : RMSE, MAE et **R²** (`1 - SSE/SST`) dans `docs/resultats_ml.md`. Meilleur modèle sur l'échantillon : régression linéaire (RMSE 1.0262, MAE 0.8015, R² 0.0888).

### Semaine 4 (inférence, restitution, délai, reprise)
```bash
scripts/init_serving.sh                                            # base serving + trigger anti-doublon
scripts/run_export_indicators.sh                                   # 253 indicateurs dans PostgreSQL
docker compose -f infra/docker-compose.dashboard.yml up -d --build  # http://localhost:8501
scripts/run_predict.sh --model linear --version v1                  # modèle chargé au démarrage
scripts/measure_latency.sh                                          # délai observé
scripts/check_resume.sh 200 --model linear --version v1            # -> docs/captures/resume_check.txt
```
Reprise vérifiée : 5 000 prédictions → arrêt → +200 notes → relance même checkpoint → 5 200, **0 doublon**.
Sur le poste de démo, le port 8501 étant occupé, le dashboard a été exposé sur `http://localhost:8502`.

## Choix techniques
- Versions figées : `apache/hadoop:3.3.6`, `apache/spark:3.5.1-python3`, `postgres:16.4`, `cp-kafka:7.6.1` (KRaft), `debezium/connect:2.7.3.Final`.
- HDFS : 1 NameNode + 2 DataNodes, volumes distincts, réplication 2. NameNode formaté une seule fois.
- Spark : 1 master + 2 workers (2 cœurs, 1 Go). Tout job passe par `spark://spark-master:7077` (jamais `local[*]`). Master limité à 1536 Mo (768 Mo → OOMKilled).
- Anti-doublons : par micro-lot dans le streaming, global (dernière note par utilisateur/film) à la lecture batch.
- Format des messages : `docs/format_messages.md`.

## Arborescence
```
infra/        docker-compose.yml (HDFS+Spark), docker-compose.ingestion.yml, hadoop-conf/
ingestion/    init_db.sql, connectors/ratings-connector.json, replay.py
streaming/    kafka_to_hdfs.py
batch/        test_spark_hdfs.py, explore_ml25m.py, indicators.py
scripts/      up, init_hdfs, register_connector, check_week1, spark_submit, run_streaming, download_data
docs/         format_messages.md, exploration_donnees.md (générée), captures/
dashboard/    (semaine 4)
```

## Dépannage
- Conteneur tué (OOMKilled) : augmenter la RAM allouée à Docker.
- `Live datanodes (0)` : `docker logs datanode1` ; vérifier que `hdfs-init` est en « Exited (0) ».
- Connecteur absent du topic : `curl localhost:8083/connectors/ratings-connector/status` ; relancer `register_connector.sh`.
- Le 1er `run_streaming.sh` télécharge le paquet Kafka (Maven Central) : prévoir une connexion internet.
