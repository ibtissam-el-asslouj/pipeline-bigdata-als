#!/usr/bin/env python3
"""Rejoue ratings.csv (MovieLens) dans PostgreSQL ; Debezium publie chaque INSERT dans Kafka.

Exemple : python3 ingestion/replay.py --limit 50000 --batch-size 500 --sleep 0.5
Dépendance : pip install psycopg2-binary
"""
import argparse, csv, os, time
import psycopg2
from psycopg2.extras import execute_values

p = argparse.ArgumentParser()
p.add_argument("--csv", default="data/ml-25m/ratings.csv")
p.add_argument("--limit", type=int, default=10000, help="nombre max de notes rejouées (0 = tout)")
p.add_argument("--skip", type=int, default=0, help="lignes à sauter (reprise d'un rejeu interrompu)")
p.add_argument("--batch-size", type=int, default=500)
p.add_argument("--sleep", type=float, default=1.0, help="pause (s) entre deux lots")
p.add_argument("--host", default=os.getenv("PGHOST", "localhost"))
p.add_argument("--port", type=int, default=int(os.getenv("PGPORT", "5432")))
p.add_argument("--user", default=os.getenv("POSTGRES_USER", "postgres"))
p.add_argument("--password", default=os.getenv("POSTGRES_PASSWORD", "postgres"))
p.add_argument("--db", default=os.getenv("POSTGRES_DB", "movielens"))
a = p.parse_args()

conn = psycopg2.connect(host=a.host, port=a.port, user=a.user, password=a.password, dbname=a.db)
cur = conn.cursor()
sql = "INSERT INTO ratings (user_id, movie_id, rating, rating_ts) VALUES %s"

sent, batch = 0, []

def flush():
    global batch, sent
    if not batch:
        return
    execute_values(cur, sql, batch)
    conn.commit()
    sent += len(batch)
    batch = []
    print(f"{sent} notes insérées", flush=True)
    time.sleep(a.sleep)

with open(a.csv, newline="") as f:
    reader = csv.reader(f)
    next(reader)  # en-tête userId,movieId,rating,timestamp
    for i, row in enumerate(reader):
        if i < a.skip:
            continue
        if a.limit and sent + len(batch) >= a.limit:
            break
        batch.append((int(row[0]), int(row[1]), float(row[2]), int(row[3])))
        if len(batch) >= a.batch_size:
            flush()
flush()
conn.close()
print(f"Terminé : {sent} notes (reprise possible avec --skip {a.skip + sent})")
