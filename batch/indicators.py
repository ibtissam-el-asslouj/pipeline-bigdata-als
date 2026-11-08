# Indicateurs batch sur l'historique archive (Spark SQL, tourne sur le cluster).
#   scripts/spark_submit.sh batch/indicators.py --min-ratings 50
#
# Relit le Parquet de /data/raw/ratings, garde la derniere note de chaque couple
# (utilisateur, film), puis calcule : resume global, distribution des notes,
# activite par utilisateur, notes par mois, films les mieux notes.
# Resultats : affiches dans le log et enregistres dans HDFS (/data/indicators).
import argparse
from pyspark.sql import SparkSession, functions as F, Window

HDFS = "hdfs://namenode:9000"

ap = argparse.ArgumentParser()
ap.add_argument("--archive", default=f"{HDFS}/data/raw/ratings")
ap.add_argument("--min-ratings", type=int, default=50,
                help="nb minimal de notes pour entrer dans le top films")
a = ap.parse_args()

spark = SparkSession.builder.appName("indicators").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(a.archive)

# une seule note par (utilisateur, film) : la plus recente
w = Window.partitionBy("user_id", "movie_id").orderBy(F.col("rating_ts").desc())
notes = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn").cache()

# --- resume global
n, users, films = notes.count(), notes.select("user_id").distinct().count(), notes.select("movie_id").distinct().count()
moy = notes.select(F.round(F.avg("rating"), 3)).first()[0]
print(f"Historique analyse : {n} notes, {users} utilisateurs, {films} films, note moyenne {moy}")

# --- distribution des notes
dist = notes.groupBy("rating").count().orderBy("rating")
dist.show(10)
dist.write.mode("overwrite").parquet(f"{HDFS}/data/indicators/distribution")

# --- activite par utilisateur
act = notes.groupBy("user_id").agg(F.count("*").alias("nb_notes"),
                                   F.round(F.avg("rating"), 2).alias("note_moyenne"))
act.orderBy(F.desc("nb_notes")).show(10)
act.write.mode("overwrite").parquet(f"{HDFS}/data/indicators/activite_utilisateurs")

# --- notes par mois
par_mois = (notes.withColumn("mois", F.date_format(F.from_unixtime("rating_ts"), "yyyy-MM"))
            .groupBy("mois").count().orderBy("mois"))
par_mois.show(5)
print(f"... ({par_mois.count()} mois au total)")
par_mois.write.mode("overwrite").parquet(f"{HDFS}/data/indicators/notes_par_mois")

# --- films les mieux notes (avec un minimum de notes pour etre fiable)
top = (notes.groupBy("movie_id")
       .agg(F.count("*").alias("nb_notes"), F.round(F.avg("rating"), 2).alias("note_moyenne"))
       .filter(F.col("nb_notes") >= a.min_ratings)
       .orderBy(F.desc("note_moyenne"), F.desc("nb_notes")))
top.show(10)
top.write.mode("overwrite").parquet(f"{HDFS}/data/indicators/top_films")

print(f"Resultats enregistres dans {HDFS}/data/indicators")
spark.stop()
