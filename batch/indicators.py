"""Semaine 2 - premiers indicateurs batch (Spark SQL) sur l'historique Parquet dans HDFS.
Résultats écrits dans hdfs:///data/indicators/<nom> (Parquet).
  scripts/spark_submit.sh batch/indicators.py --min-ratings 5
"""
import argparse
from pyspark.sql import SparkSession, Window, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--src", default="hdfs://namenode:8020/data/raw/ratings")
ap.add_argument("--movies", default="hdfs://namenode:8020/data/ref/movies.csv")
ap.add_argument("--out", default="hdfs://namenode:8020/data/indicators")
ap.add_argument("--min-ratings", type=int, default=50, help="seuil min de notes par film pour le top")
ap.add_argument("--top", type=int, default=20)
a = ap.parse_args()

spark = SparkSession.builder.appName("indicators").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = spark.read.parquet(a.src).filter(F.col("user_id") > 0)  # ignore la note de test (user_id = 0)
# dédoublonnage global : on garde la note la plus récente par (utilisateur, film)
w = Window.partitionBy("user_id", "movie_id").orderBy(F.col("rating_ts").desc())
df = raw.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn").cache()
df.createOrReplaceTempView("ratings")
movies = (spark.read.option("header", True).csv(a.movies)
          .select(F.col("movieId").cast("int").alias("movie_id"), "title", "genres"))

def save(name, d):
    d.write.mode("overwrite").parquet(f"{a.out}/{name}")
    print(f"\n=== {name} ===")
    d.show(a.top, truncate=False)

save("global", spark.sql("""
    SELECT COUNT(*) AS nb_notes, COUNT(DISTINCT user_id) AS nb_users, COUNT(DISTINCT movie_id) AS nb_films,
           ROUND(AVG(rating), 3) AS note_moyenne,
           MIN(rating_dt) AS premiere_note, MAX(rating_dt) AS derniere_note
    FROM ratings"""))
save("distribution_notes", spark.sql("""
    SELECT rating, COUNT(*) AS nb, ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
    FROM ratings GROUP BY rating ORDER BY rating"""))
save("activite_utilisateurs", spark.sql("""
    SELECT MIN(c) AS min, ROUND(AVG(c), 1) AS moyenne, PERCENTILE_APPROX(c, 0.5) AS mediane, MAX(c) AS max
    FROM (SELECT user_id, COUNT(*) AS c FROM ratings GROUP BY user_id)"""))
save("notes_par_mois", spark.sql("""
    SELECT DATE_FORMAT(rating_dt, 'yyyy-MM') AS mois, COUNT(*) AS nb_notes, ROUND(AVG(rating), 3) AS note_moyenne
    FROM ratings GROUP BY 1 ORDER BY 1"""))
top = (df.groupBy("movie_id").agg(F.count("*").alias("nb_notes"), F.round(F.avg("rating"), 3).alias("note_moyenne"))
       .filter(F.col("nb_notes") >= a.min_ratings)
       .join(movies, "movie_id", "left")
       .orderBy(F.desc("note_moyenne"), F.desc("nb_notes")))
save("top_films", top)
spark.stop()
