"""Étudiant 3 - Régression de la note à partir des variables (LinearRegression ou GBTRegressor).
  scripts/spark_submit.sh batch/ml/train_regression.py --model linear
  scripts/spark_submit.sh batch/ml/train_regression.py --model gbt --fit-frac 0.3
Le pipeline sauvegardé contient VectorAssembler + modèle ; les statistiques (moyennes, comptes) sont
sauvegardées à côté (/models/<model>/<version>_stats) pour l'inférence en streaming."""
import argparse, datetime
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression
from ml_common import (MODELS, SEED, get_spark, load_train, load_test, evaluate, clip, save_predictions,
                       save_metadata)
from features import FEATURES, compute_stats, add_features, save_stats

ap = argparse.ArgumentParser()
ap.add_argument("--model", choices=["linear", "gbt"], required=True)
ap.add_argument("--version", default="v1")
ap.add_argument("--iters", type=int, default=20, help="GBT : nombre d'arbres")
ap.add_argument("--depth", type=int, default=5, help="GBT : profondeur")
ap.add_argument("--fit-frac", type=float, default=1.0, help="part de l'entraînement utilisée pour apprendre")
a = ap.parse_args()

spark = get_spark(f"train_{a.model}")
train, test = load_train(spark), load_test(spark)
gm, u, m = compute_stats(train)
tr = add_features(train, gm, u, m, loo=True)
te = add_features(test, gm, u, m)
if a.fit_frac < 1.0:
    tr = tr.sample(fraction=a.fit_frac, seed=SEED)
tr = tr.cache()

reg = (LinearRegression(featuresCol="features", labelCol="rating") if a.model == "linear" else
       GBTRegressor(featuresCol="features", labelCol="rating", maxIter=a.iters, maxDepth=a.depth, seed=SEED))
model = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"), reg]).fit(tr)

pred = clip(model.transform(te))
metrics = evaluate(pred)
print(a.model, a.__dict__, metrics)

model.write().overwrite().save(f"{MODELS}/{a.model}/{a.version}")
save_stats(spark, gm, u, m, f"{MODELS}/{a.model}/{a.version}_stats")
save_predictions(pred, a.model)
save_metadata(spark, a.model, a.version, {"params": a.__dict__, "features": FEATURES, "metrics": metrics,
              "global_mean": gm, "trained_at": datetime.datetime.now().isoformat(timespec="seconds")})
spark.stop()
