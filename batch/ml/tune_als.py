"""Étudiant 2 - Tuning d'ALS (la seule technique réglée, comme l'exige la fiche).
Validation interne sur l'entraînement (80/20) ; le test n'est utilisé qu'à la fin.
  scripts/spark_submit.sh batch/ml/tune_als.py            (grille 3x3)
  scripts/spark_submit.sh batch/ml/tune_als.py --small    (grille 2x2, plus rapide)"""
import argparse, datetime
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import functions as F
from ml_common import (DOCS, MODELS, SEED, get_spark, load_train, load_test, global_mean, evaluate, clip,
                       fill_missing, save_predictions, save_metadata)

ap = argparse.ArgumentParser()
ap.add_argument("--small", action="store_true")
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--version", default="tuned")
a = ap.parse_args()

spark = get_spark("tune_als")
train, test = load_train(spark).cache(), load_test(spark)
gm = global_mean(train)

als = ALS(userCol="user_id", itemCol="movie_id", ratingCol="rating", maxIter=a.iters,
          coldStartStrategy="drop", seed=SEED)          # "drop" : sinon RMSE = NaN pendant la validation
ranks, regs = ([5, 10], [0.05, 0.3]) if a.small else ([5, 10, 20], [0.05, 0.1, 0.3])
grid = ParamGridBuilder().addGrid(als.rank, ranks).addGrid(als.regParam, regs).build()
ev = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
tvs = TrainValidationSplit(estimator=als, estimatorParamMaps=grid, evaluator=ev, trainRatio=0.8, seed=SEED)
tv_model = tvs.fit(train)                                # réentraîne le meilleur sur tout l'entraînement

rows = sorted([(p[als.rank], p[als.regParam], round(m, 4)) for p, m in zip(grid, tv_model.validationMetrics)],
              key=lambda r: r[2])
best = tv_model.bestModel
best.setColdStartStrategy("nan")
pred = clip(fill_missing(best.transform(test), gm))
metrics = evaluate(pred)
print("Essais (rank, regParam, RMSE validation) :", rows)
print("Meilleur :", rows[0], "-> test :", metrics)

best.write().overwrite().save(f"{MODELS}/als/{a.version}")
save_predictions(pred, "als_tuned")
save_metadata(spark, "als", a.version, {"best": {"rank": rows[0][0], "regParam": rows[0][1]}, "trials": rows,
              "metrics": metrics, "global_mean": gm,
              "trained_at": datetime.datetime.now().isoformat(timespec="seconds")})

md = ["# Tuning d'ALS", "", f"Validation interne 80/20 sur l'entraînement, maxIter = {a.iters}.", "",
      "| rank | regParam | RMSE validation |", "|---|---|---|"] + [f"| {r[0]} | {r[1]} | {r[2]} |" for r in rows]
md += ["", f"Meilleur réglage : rank = {rows[0][0]}, regParam = {rows[0][1]} -> RMSE test = {metrics['rmse']}.", ""]
open(f"{DOCS}/tuning_als.md", "w", encoding="utf-8").write("\n".join(md))
spark.stop()
