# Prepare les donnees ML : nettoyage + decoupage temporel entraînement/test.
#   scripts/spark_submit.sh batch/ml/prepare_data.py --sample-pct 10     (test rapide)
#   scripts/spark_submit.sh batch/ml/prepare_data.py                     (jeu complet)
#
# Decoupage PAR DATE (quantile 80/20 sur rating_ts) : on ne predit jamais le passe
# avec le futur. Deterministe : meme coupure et meme echantillon sur tous les PC.
import argparse
from pyspark.sql import Window, functions as F
from ml_common import HDFS, TRAIN, TEST, GRAINE, get_spark, save_doc

ap = argparse.ArgumentParser()
ap.add_argument("--ratings", default=f"{HDFS}/data/ref/ratings.csv")
ap.add_argument("--sample-pct", type=int, default=100, help="% d'utilisateurs conserves (hash deterministe)")
ap.add_argument("--cutoff-quantile", type=float, default=0.8, help="part des notes les plus anciennes dans l'entrainement")
a = ap.parse_args()

spark = get_spark("prepare_data")

df = (spark.read.option("header", True).csv(a.ratings)
      .select(F.col("userId").cast("int").alias("user_id"),
              F.col("movieId").cast("int").alias("movie_id"),
              F.col("rating").cast("double").alias("rating"),
              F.col("timestamp").cast("long").alias("rating_ts"))
      .dropna()
      .filter((F.col("rating") >= 0.5) & (F.col("rating") <= 5.0) & (F.col("user_id") > 0)))

# une seule note par (utilisateur, film) : la plus recente (securite anti-doublons)
w = Window.partitionBy("user_id", "movie_id").orderBy(F.col("rating_ts").desc())
df = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

# echantillon deterministe : le hash de user_id ne depend pas de l'ordre des lignes
if a.sample_pct < 100:
    df = df.filter(F.pmod(F.hash("user_id"), F.lit(100)) < a.sample_pct)
df = df.cache()

cutoff = df.approxQuantile("rating_ts", [a.cutoff_quantile], 0.001)[0]
train = df.filter(F.col("rating_ts") <= cutoff)
test = df.filter(F.col("rating_ts") > cutoff)
train.write.mode("overwrite").parquet(TRAIN)
test.write.mode("overwrite").parquet(TEST)

# document docs/split.md : chiffres du decoupage (recopie ensuite dans le depot)
train, test = spark.read.parquet(TRAIN), spark.read.parquet(TEST)
n_tr, n_te = train.count(), test.count()
new_users = test.select("user_id").distinct().join(train.select("user_id").distinct(), "user_id", "left_anti").count()
new_films = test.select("movie_id").distinct().join(train.select("movie_id").distinct(), "movie_id", "left_anti").count()
n_users_te = test.select("user_id").distinct().count()
n_films_te = test.select("movie_id").distinct().count()
date_coupure = spark.range(1).select(F.from_unixtime(F.lit(int(cutoff)), "dd/MM/yyyy")).first()[0]

save_doc("split.md", [
    "# Donnees et decoupage temporel", "",
    f"- Echantillon : {a.sample_pct} % des utilisateurs (deterministe, hash de user_id).",
    f"- Date de coupure : **{date_coupure}** (quantile {a.cutoff_quantile} de rating_ts).",
    "- Entrainement = notes jusqu'a la coupure ; test = notes apres.",
    "- On ne predit jamais le passe avec le futur (pas de fuite d'information).", "",
    "| | Entrainement | Test |", "|---|---|---|",
    f"| Notes | {n_tr:,} | {n_te:,} |",
    f"| Utilisateurs inconnus de l'entrainement | - | {new_users:,} / {n_users_te:,} |",
    f"| Films inconnus de l'entrainement | - | {new_films:,} / {n_films_te:,} |", "",
    "Les utilisateurs et films inconnus (demarrage a froid) recoivent une prediction de repli (moyenne).",
])
print(f"Date de coupure : {date_coupure}")
print(f"Entrainement : {n_tr:,} notes | Test : {n_te:,} notes")
print(f"Demarrage a froid : {new_users:,} utilisateurs et {new_films:,} films du test inconnus de l'entrainement")
spark.stop()
