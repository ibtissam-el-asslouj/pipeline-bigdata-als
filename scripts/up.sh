#!/usr/bin/env bash
# Démarre les deux piles (HDFS+Spark, puis PostgreSQL+Kafka+Debezium) sur le réseau partagé bigdata-net.
set -euo pipefail
cd "$(dirname "$0")/../infra"
[ -f ../.env ] && set -a && . ../.env && set +a
docker network inspect bigdata-net >/dev/null 2>&1 || docker network create bigdata-net
docker compose -f docker-compose.yml up -d
docker compose -f docker-compose.ingestion.yml up -d
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.ingestion.yml ps
