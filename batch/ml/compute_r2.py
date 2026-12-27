"""Métrique complémentaire (semaine 3) : R² = 1 - SSE/SST sur le même jeu de test.
Soumission : scripts/spark_submit.sh batch/ml/compute_r2.py
SST = somme des carrés des écarts à la moyenne des notes du test ; SSE = somme des
carrés des erreurs du modèle. R² = 1 correspond à une prédiction parfaite,
R² = 0 à un modèle qui se contente de prédire la moyenne du test."""
from pyspark.sql import functions as F
from ml_common import PRED, get_spark, load_test

spark = get_spark("compute_r2")
test = load_test(spark).select("user_id", "movie_id", "rating")
mean_test = float(test.agg(F.avg("rating")).first()[0])
sst = float(test.agg(F.sum(F.pow(F.col("rating") - F.lit(mean_test), 2))).first()[0])
print(f"Moyenne du test : {mean_test:.4f} | SST : {sst:,.2f} | n : {test.count():,}")

names = ["baseline_global", "baseline_film", "als", "als_tuned", "linear", "gbt"]
rows = []
for name in names:
    pred = spark.read.parquet(f"{PRED}/{name}").select("user_id", "movie_id", "rating", "prediction")
    sse, mae, n = pred.agg(
        F.sum(F.pow(F.col("rating") - F.col("prediction"), 2)),
        F.avg(F.abs(F.col("rating") - F.col("prediction"))),
        F.count("*")).first()
    rmse = (sse / n) ** 0.5
    r2 = 1.0 - sse / sst
    rows.append((name, rmse, mae, r2, n))
    print(f"{name:18s} | RMSE {rmse:.4f} | MAE {mae:.4f} | R2 {r2:.4f} | n {n:,}")

spark.stop()
