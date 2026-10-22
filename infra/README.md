# Infrastructure

Dossier de l'etudiant 3 (et de l'etudiant 1 pour `docker-compose.ingestion.yml`).

A produire :
- `docker-compose.yml` : HDFS (1 NameNode, 2 DataNodes, replication 2, volumes persistants distincts) et Spark (1 master, 2 workers)
- `docker-compose.ingestion.yml` : PostgreSQL (`wal_level=logical`), Kafka, Kafka Connect avec Debezium
- Dockerfiles et configurations (fichiers de configuration HDFS, etc.)
- Toutes les versions d'images fixees (jamais `latest`)

Verifications attendues :
- `hdfs dfsadmin -report` : 2 DataNodes actifs ; `hdfs fsck` : 2 replicas par bloc
- Interface du master Spark : 2 workers ALIVE ; jobs soumis avec `--master spark://spark-master:7077`
