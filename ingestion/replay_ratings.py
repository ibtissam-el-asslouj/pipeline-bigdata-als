#!/usr/bin/env python3
"""Rejoue des notes de MovieLens (ratings.csv) dans PostgreSQL, comme si elles
arrivaient en continu dans le systeme de production. Debezium les publie ensuite
dans Kafka, Spark les archive dans HDFS : c'est la source de tout le pipeline.

Exemples :
  python3 ingestion/replay_ratings.py --limit 500        # 500 notes, du debut
  python3 ingestion/replay_ratings.py --skip 500 --limit 500   # les 500 suivantes
  python3 ingestion/replay_ratings.py --end-date 2019-07-01    # jusqu'a la date
  python3 ingestion/replay_ratings.py                    # tout le fichier (long)

Aucune dependance : Python standard + la commande docker (les notes sont envoyees
a PostgreSQL avec COPY, l'insertion rapide integree de PostgreSQL).
"""
import argparse
import csv
import subprocess
import sys
import time
from datetime import date

CONTAINER = "postgres"
PSQL = ["docker", "exec", "-i", CONTAINER, "psql", "-U", "postgres", "-d", "movielens",
        "-v", "ON_ERROR_STOP=1",
        "-c", "\\copy ratings(user_id, movie_id, rating, rating_ts) FROM STDIN WITH (FORMAT csv)"]


def send_chunk(rows):
    """Insere un paquet de lignes CSV (userId,movieId,rating,timestamp) via COPY."""
    payload = "".join(",".join(r) + "\n" for r in rows)
    res = subprocess.run(PSQL, input=payload, capture_output=True, text=True)
    if res.returncode != 0:
        sys.exit("Erreur psql :\n" + res.stderr)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="data/ml-25m/ratings.csv")
    ap.add_argument("--limit", type=int, default=0, help="nombre max de notes a inserer (0 = tout)")
    ap.add_argument("--skip", type=int, default=0, help="nombre de notes a sauter au debut")
    ap.add_argument("--end-date", help="ne rejouer que les notes du %s ou avant (AAAA-MM-JJ)" % "rating_ts")
    ap.add_argument("--batch-size", type=int, default=5000, help="taille des paquets COPY")
    a = ap.parse_args()

    ts_max = None
    if a.end_date:
        ts_max = int(time.mktime(date.fromisoformat(a.end_date).timetuple()))

    inserted = 0   # lignes envoyees a PostgreSQL
    accepted = 0   # lignes retenues (envoyees + dans le tampon courant)
    skipped = 0
    chunk = []
    t0 = time.time()
    with open(a.csv, newline="") as f:
        reader = csv.reader(f)
        header = next(reader)  # userId,movieId,rating,timestamp
        assert header[:4] == ["userId", "movieId", "rating", "timestamp"], header[:4]
        for row in reader:
            if len(row) < 4:
                continue
            if ts_max is not None and int(row[3]) > ts_max:
                continue
            if skipped < a.skip:
                skipped += 1
                continue
            if a.limit and accepted >= a.limit:
                break
            chunk.append(row[:4])
            accepted += 1
            if len(chunk) >= a.batch_size:
                send_chunk(chunk)
                inserted += len(chunk)
                chunk = []
                print(f"{inserted} notes inserees... ({time.time() - t0:.0f} s)", flush=True)
    if chunk:
        send_chunk(chunk)
        inserted += len(chunk)
    print(f"Termine : {inserted} notes inserees dans PostgreSQL ({time.time() - t0:.0f} s).")


if __name__ == "__main__":
    main()
