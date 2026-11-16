"""Étudiant 2 - Copie les indicateurs batch (HDFS /data/indicators) vers la table indicators de PostgreSQL.
  scripts/run_export_indicators.sh   (indicators.py doit avoir été exécuté avant)"""
import os, sys
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "streaming"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "ml"))
from ml_common import HDFS  # noqa: E402

BASE = f"{HDFS}/data/indicators"
spark = SparkSession.builder.appName("export_indicators").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

g = spark.read.parquet(f"{BASE}/global").first()
glob = spark.createDataFrame([("global", k, float(g[k]), None) for k in ["nb_notes", "nb_users", "nb_films", "note_moyenne"]],
                             "indicator string, label string, value double, extra string")
dist = spark.read.parquet(f"{BASE}/distribution_notes").select(
    F.lit("distribution_notes").alias("indicator"), F.col("rating").cast("string").alias("label"),
    F.col("nb").cast("double").alias("value"), F.col("pct").cast("string").alias("extra"))
mois = spark.read.parquet(f"{BASE}/notes_par_mois").select(
    F.lit("notes_par_mois").alias("indicator"), F.col("mois").alias("label"),
    F.col("nb_notes").cast("double").alias("value"), F.col("note_moyenne").cast("string").alias("extra"))
top = spark.read.parquet(f"{BASE}/top_films").limit(20).select(
    F.lit("top_films").alias("indicator"), F.coalesce(F.col("title"), F.col("movie_id").cast("string")).alias("label"),
    F.col("note_moyenne").cast("double").alias("value"), F.col("nb_notes").cast("string").alias("extra"))

all_rows = glob.unionByName(dist).unionByName(mois).unionByName(top)
from serving_sink import JDBC_URL, PROPS  # noqa: E402
all_rows.write.jdbc(JDBC_URL, "indicators", mode="overwrite", properties={**PROPS, "truncate": "true"})
print(f"{all_rows.count()} indicateurs exportés vers PostgreSQL")
spark.stop()
