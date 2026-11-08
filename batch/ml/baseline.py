# References simples (baselines) : la boussole a laquelle comparer ALS et la regression.
#   scripts/spark_submit.sh batch/ml/baseline.py
#
# - baseline_global : predire la moyenne globale des notes (entrainement)
# - baseline_film   : predire la moyenne du film (repli : moyenne globale si film inconnu)
# Un modele serieux doit faire mieux (RMSE plus petit) que ces deux-la.
from pyspark.sql import functions as F
from ml_common import TRAIN, TEST, PRED, evaluate, get_spark

spark = get_spark("baseline")

train = spark.read.parquet(TRAIN)
test = spark.read.parquet(TEST)
moyenne_globale = train.select(F.avg("rating")).first()[0]
print(f"Moyenne globale de l'entrainement : {moyenne_globale:.4f}")

# --- 1) moyenne globale : la meme prediction pour tout le monde
pred_g = test.withColumn("prediction", F.lit(moyenne_globale))
rmse, mae = evaluate(pred_g)
print(f"baseline_global : RMSE = {rmse:.4f} | MAE = {mae:.4f}")
pred_g.select("user_id", "movie_id", "rating", "prediction") \
      .write.mode("overwrite").parquet(f"{PRED}/baseline_global")

# --- 2) moyenne par film : deja bien meilleur pour les films tres notes
moyennes_films = train.groupBy("movie_id").agg(F.avg("rating").alias("moyenne_film"))
pred_f = (test.join(moyennes_films, "movie_id", "left")
          .withColumn("prediction", F.coalesce("moyenne_film", F.lit(moyenne_globale)))
          .select("user_id", "movie_id", "rating", "prediction"))
rmse, mae = evaluate(pred_f)
print(f"baseline_film   : RMSE = {rmse:.4f} | MAE = {mae:.4f}")
pred_f.write.mode("overwrite").parquet(f"{PRED}/baseline_film")

spark.stop()
