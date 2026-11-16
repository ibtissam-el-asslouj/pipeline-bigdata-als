"""Étudiant 4 - Vérifie que les modèles sauvegardés se rechargent et prédisent, y compris pour un
utilisateur inconnu et un film inconnu (jalon : « modèle prêt pour l'inférence »).
  scripts/spark_submit.sh batch/ml/check_model_load.py --als-version tuned"""
import argparse
from pyspark.ml import PipelineModel
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import functions as F
from ml_common import MODELS, get_spark, load_test, load_metadata, fill_missing, clip
from features import add_features, load_stats

ap = argparse.ArgumentParser()
ap.add_argument("--als-version", default="v1")
ap.add_argument("--reg-version", default="v1")
a = ap.parse_args()

spark = get_spark("check_model_load")
known = load_test(spark).limit(1)
cases = (known.withColumn("cas", F.lit("connu"))
         .unionByName(known.withColumn("user_id", F.lit(-1)).withColumn("cas", F.lit("utilisateur inconnu")))
         .unionByName(known.withColumn("movie_id", F.lit(-1)).withColumn("cas", F.lit("film inconnu"))))

try:
    gm = load_metadata(spark, "als", a.als_version)["global_mean"]
    als = ALSModel.load(f"{MODELS}/als/{a.als_version}")
    als.setColdStartStrategy("nan")
    print("== ALS", a.als_version)
    clip(fill_missing(als.transform(cases), gm)).select("cas", "rating", "prediction").show(truncate=False)
except Exception as e:
    print("ALS : modèle introuvable ou illisible ->", str(e)[:200])

for tech in ["linear", "gbt"]:
    try:
        model = PipelineModel.load(f"{MODELS}/{tech}/{a.reg_version}")
        gm, u, m = load_stats(spark, f"{MODELS}/{tech}/{a.reg_version}_stats")
        print("==", tech, a.reg_version)
        clip(model.transform(add_features(cases, gm, u, m))).select("rating", "prediction").show(truncate=False)
    except Exception as e:
        print(tech, ": modèle introuvable ou illisible ->", str(e)[:200])
spark.stop()
