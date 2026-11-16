#!/usr/bin/env bash
# Crée la base "serving" dans PostgreSQL et applique restitution/init_serving.sql (rejouable).
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] && set -a && . ./.env && set +a
U="${POSTGRES_USER:-postgres}"
docker exec postgres psql -U "$U" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='serving'" | grep -q 1 \
  || docker exec postgres psql -U "$U" -d postgres -c "CREATE DATABASE serving"
docker exec -i postgres psql -U "$U" -d serving < restitution/init_serving.sql
docker exec postgres psql -U "$U" -d serving -c "\dt"
