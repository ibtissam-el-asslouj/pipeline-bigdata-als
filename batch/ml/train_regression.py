# Entraîne les deux modeles de regression : lineaire et GBT (arbres).
#   scripts/spark_submit.sh batch/ml/train_regression.py --model linear
#   EXEC_MEM=900m scripts/spark_submit.sh batch/ml/train_regression.py --model gbt --fit-frac 0.3
#
# Les variables (features.py) sont construites sur l'entrainement seulement.
# Le modele est sauvegarde avec ses statistiques (_stats) pour l'inference de la semaine 4.
import argparse
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, GBTRegressor
from pyspark.sql import functions as F
from ml_common import TRAIN, TEST, PRED, MODELS, evaluate, get_spark, save_doc
from features import calculer_stats_train, construire_features, VARIABLES

ap = argparse.ArgumentParser()
ap.add_argument("--model", choices=["linear", "gbt"], required=True)
ap.add_argument("--version", default="v1")
ap.add_argument("--fit-frac", type=float, default=1.0, help="fraction des notes d'entrainement utilisees (GBT est lent)")
a = ap.parse_args()

spark = get_spark(f"train_{a.model}")

train = spark.read.parquet(TRAIN)
test = spark.read.parquet(TEST)
if a.fit_frac < 1.0:
    train = train.sample(fraction=a.fit_frac, seed=42)

stats_users, stats_films = calculer_stats_train(train)
train_f = construire_features(train, stats_users, stats_films, entrainement=True)
test_f = construire_features(test, stats_users, stats_films, entrainement=False)

assembler = VectorAssembler(inputCols=VARIABLES, outputCol="features", handleInvalid="skip")

if a.model == "linear":
    modele = LinearRegression(featuresCol="features", labelCol="rating", regParam=0.1)
else:
    modele = GBTRegressor(featuresCol="features", labelCol="rating", maxDepth=5, maxIter=30, seed=42)

pipeline_modele = modele.fit(assembler.transform(train_f).cache())

# predictions : sur l'entrainement (pour voir le sur-apprentissage) et sur le test
train_pred = pipeline_modele.transform(assembler.transform(train_f))
test_pred = pipeline_modele.transform(assembler.transform(test_f)) \
    .select("user_id", "movie_id", "rating", "prediction").cache()
rmse_tr, mae_tr = evaluate(train_pred)
rmse_te, mae_te = evaluate(test_pred)
print(f"[{a.model}] RMSE entrainement = {rmse_tr:.4f} | RMSE test = {rmse_te:.4f}")
print(f"[{a.model}] MAE  entrainement = {mae_tr:.4f} | MAE  test = {mae_te:.4f}")

test_pred.write.mode("overwrite").parquet(f"{PRED}/{a.model}")
pipeline_modele.write().overwrite().save(f"{MODELS}/{a.model}/{a.version}")
stats_users.write.mode("overwrite").parquet(f"{MODELS}/{a.model}/{a.version}_stats_u")
stats_films.write.mode("overwrite").parquet(f"{MODELS}/{a.model}/{a.version}_stats_m")

# fiche du modele : parametres et metriques (rechargeable sans reentrainer)
meta = spark.createDataFrame(
    [(l,) for l in [f"modele = {a.model}", f"rmse_test = {rmse_te:.4f}", f"mae_test = {mae_te:.4f}",
                    f"rmse_train = {rmse_tr:.4f}", f"nb_notes_train = {train.count()}"]],
    ["meta"])
meta.write.mode("overwrite").csv(f"{MODELS}/{a.model}/{a.version}_meta")

save_doc(f"{a.model}_resultats.md", [
    f"# Regression ({a.model})", "",
    f"- RMSE entrainement : {rmse_tr:.4f} | RMSE test : {rmse_te:.4f}",
    f"- MAE  entrainement : {mae_tr:.4f} | MAE  test : {mae_te:.4f}",
    f"- Notes d'entrainement utilisees : {train.count():,}",
    f"- Ecart entrainement/test : {abs(rmse_tr - rmse_te):.4f} (petit = pas de sur-apprentissage ;",
    "  grand = le modele colle trop aux notes d'entrainement).",
])
spark.stop()
