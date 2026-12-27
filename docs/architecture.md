# Architecture du pipeline

Schéma des flux :

```
ratings.csv (HDFS /data/ref)
   └─> ingestion/replay.py -> PostgreSQL (movielens.ratings, wal_level=logical)
          -> Debezium (Kafka Connect) -> Kafka (movielens.public.ratings)
                ├─ [voie froide] streaming/kafka_to_hdfs.py -> HDFS /data/raw/ratings (Parquet, /checkpoints/ratings_raw)
                │       -> batch/indicators.py (Spark SQL) -> HDFS /data/indicators
                │       -> batch/export_indicators.py -> PostgreSQL serving.indicators -> Dashboard
                └─ [voie chaude] streaming/predict_stream.py (modèle chargé au démarrage, /checkpoints/predictions)
                        -> streaming/serving_sink.py / restitution/init_serving.sql
                        -> PostgreSQL serving.predictions (clé unique + trigger ON CONFLICT DO NOTHING)
                        -> Dashboard Streamlit
```

## Services

| Service | Rôle | Image et version | Port(s) |
|---|---|---|---|
| namenode | Métadonnées HDFS | `apache/hadoop:3.3.6` | 9870 |
| datanode1 | Stockage blocs HDFS (volume `hdfs_dn1`) | `apache/hadoop:3.3.6` | 9864 |
| datanode2 | Stockage blocs HDFS (volume `hdfs_dn2`) | `apache/hadoop:3.3.6` | 9865 → 9864 |
| spark-master | Master Spark + drivers (`spark-submit`) | `apache/spark:3.5.1-python3` | 7077, 8080 |
| spark-worker1 | Executor Spark (2 cœurs, 1 Go) | `apache/spark:3.5.1-python3` | 8081 |
| spark-worker2 | Executor Spark (2 cœurs, 1 Go) | `apache/spark:3.5.1-python3` | 8082 → 8081 |
| postgres | Source OLTP `movielens` + restitution `serving` | `postgres:16.4` | 5432 |
| kafka | Broker KRaft, topic `movielens.public.ratings` | `confluentinc/cp-kafka:7.6.1` | 29092 |
| connect (Debezium) | CDC Postgres → Kafka, connecteur `ratings-connector` | `quay.io/debezium/connect:2.7.3.Final` | 8083 |
| dashboard | Tableau de bord Streamlit (bonus) | build local `dashboard/Dockerfile` (Python + Streamlit + psycopg2) | 8501 (8502 sur le poste de démo, 8501 occupé) |

Réseau commun : `bigdata-net`. Volumes HDFS distincts : `hdfs_nn`, `hdfs_dn1`, `hdfs_dn2`. Réplication HDFS = 2 (`hdfs-site.xml`).

## Versions

| Composant | Version |
|---|---|
| Hadoop | 3.3.6 |
| Spark | 3.5.1 (PySpark, Python 3) |
| Scala | 2.12 |
| Connecteur Kafka de Spark | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` |
| Kafka | 7.6.1 (mode KRaft) |
| Debezium | 2.7.3.Final |
| PostgreSQL | 16.4 |

## Ressources des machines de développement

| Membre | Système | RAM | CPU | RAM allouée à Docker |
|---|---|---|---|---|
| Ibtissam EL ASSLOUJ (poste de démonstration) | Windows 11 (Docker Desktop / WSL2) | ~16 Go | 8 | ~16 Go |

Contraintes relevées : `spark-master` limité à 1536 Mo (768 Mo → OOMKilled) ; les deux jobs streaming simultanés nécessiteraient 3 Go selon `docs/GUIDE_SEMAINE4.md` (A3). Tous les jobs sont soumis au cluster via `spark://spark-master:7077`, jamais en `local[*]`.
