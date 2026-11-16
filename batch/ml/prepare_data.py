"""Étudiant 1 - Nettoyage et découpage temporel entraînement / test.
  scripts/spark_submit.sh batch/ml/prepare_data.py --sample-pct 10      (test rapide)
  scripts/spark_submit.sh batch/ml/prepare_data.py                      (jeu complet)
Le découpage est déterministe (même coupure, même échantillon) : chaque PC obtient les mêmes données."""
import argparse
from pyspark.sql import Window, functions as F
from ml_common import HDFS, DOCS, TRAIN, TEST, get_spark

ap = argparse.ArgumentParser()
ap.add_argument("--ratings", default=f"{HDFS}/data/ref/ratings.csv")
ap.add_argument("--sample-pct", type=int, default=100, help="% d'utilisateurs conservés (déterministe)")
ap.add_argument("--cutoff-quantile", type=float, default=0.8, help="part des notes (les plus anciennes) dans l'entraînement")
a = ap.parse_args()

spark = get_spark("prepare_data")
df = (spark.read.option("header", True).csv(a.ratings)
      .select(F.col("userId").cast("int").alias("user_id"), F.col("movieId").cast("int").alias("movie_id"),
              F.col("rating").cast("double"), F.col("timestamp").cast("long").alias("rating_ts"))
      .dropna()
      .filter((F.col("rating") >= 0.5) & (F.col("rating") <= 5.0) & (F.col("user_id") > 0)))

# une seule note par (utilisateur, film) : la plus récente
w = Window.partitionBy("user_id", "movie_id").orderBy(F.col("rating_ts").desc())
df = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

if a.sample_pct < 100:
    df = df.filter(F.pmod(F.hash("user_id"), F.lit(100)) < a.sample_pct)
df = df.cache()

cutoff = df.approxQuantile("rating_ts", [a.cutoff_quantile], 0.001)[0]
train = df.filter(F.col("rating_ts") <= cutoff)
test = df.filter(F.col("rating_ts") > cutoff)
train.write.mode("overwrite").parquet(TRAIN)
test.write.mode("overwrite").parquet(TEST)

train, test = spark.read.parquet(TRAIN), spark.read.parquet(TEST)
n_tr, n_te = train.count(), test.count()
new_users = test.select("user_id").distinct().join(train.select("user_id").distinct(), "user_id", "left_anti").count()
new_movies = test.select("movie_id").distinct().join(train.select("movie_id").distinct(), "movie_id", "left_anti").count()
n_users_te = test.select("user_id").distinct().count()
n_movies_te = test.select("movie_id").distinct().count()
date = spark.range(1).select(F.from_unixtime(F.lit(int(cutoff)), "dd/MM/yyyy")).first()[0]

lines = ["# Données et découpage temporel", "",
         f"- Échantillon : {a.sample_pct} % des utilisateurs (déterministe, hash de user_id).",
         f"- Date de coupure : **{date}** (quantile {a.cutoff_quantile} de rating_ts, valeur {int(cutoff)}).",
         "- Entraînement = notes jusqu'à la coupure ; test = notes après. On ne prédit jamais le passé avec le futur.", "",
         "| | Entraînement | Test |", "|---|---|---|",
         f"| Notes | {n_tr:,} | {n_te:,} |",
         f"| Utilisateurs inconnus de l'entraînement | - | {new_users:,} / {n_users_te:,} |",
         f"| Films inconnus de l'entraînement | - | {new_movies:,} / {n_movies_te:,} |", "",
         "Les utilisateurs et films inconnus (démarrage à froid) reçoivent une prédiction de repli (moyenne).", ""]
open(f"{DOCS}/split.md", "w", encoding="utf-8").write("\n".join(lines))
print("\n".join(lines))
spark.stop()
