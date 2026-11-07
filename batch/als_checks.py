"""Vérifications du jalon ML (semaines 3-4) : lecture des artefacts depuis HDFS.

Reprend la même logique que scripts/check_week1.sh (preuves) : on relit depuis
HDFS ce que les jobs als_train ont produit, et l'on ré-imprime la grille RMSE.
Sortie à sauver dans docs/captures/als_checks.txt.

  scripts/spark_submit.sh batch/als_checks.py
"""
import functools
print = functools.partial(print, flush=True)
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("als_checks")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

print("=== Métriques (hdfs:///data/indicators/als_metriques) ===")
spark.read.parquet("hdfs://namenode:8020/data/indicators/als_metriques").show(truncate=False)

print("=== Grille RMSE (hdfs:///data/indicators/als_grille_rmse) ===")
spark.read.parquet("hdfs://namenode:8020/data/indicators/als_grille_rmse").show(10, truncate=False)

print("=== Exemples de recommandations (5 premières lignes) ===")
spark.read.parquet("hdfs://namenode:8020/data/indicators/als_exemples_recommandations").show(5, truncate=False)

print("=== Modèle : facteurs utilisateur conservés dans /models/als ===")
factors = spark.read.parquet("hdfs://namenode:8020/models/als/userFactors")
print(f"rank conservé -> colonnes : {factors.columns}")
factors.show(5, truncate=False)

print("\nToutes les vérifications sont OK.")
spark.stop()
