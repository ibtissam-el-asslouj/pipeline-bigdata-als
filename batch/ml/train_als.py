"""Étudiant 2 - ALS (Spark ML) avec paramètres par défaut raisonnables.
  scripts/spark_submit.sh batch/ml/train_als.py --rank 10 --reg 0.1 --iters 10 --version v1"""
import argparse, datetime
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from ml_common import (get_spark, load_train, load_test, global_mean, evaluate, clip, fill_missing,
                       save_predictions, save_metadata, MODELS, SEED)

ap = argparse.ArgumentParser()
ap.add_argument("--rank", type=int, default=10)
ap.add_argument("--reg", type=float, default=0.1)
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--version", default="v1")
a = ap.parse_args()

spark = get_spark("train_als")
train, test = load_train(spark).cache(), load_test(spark)
gm = global_mean(train)

als = ALS(userCol="user_id", itemCol="movie_id", ratingCol="rating", rank=a.rank, regParam=a.reg,
          maxIter=a.iters, coldStartStrategy="nan", seed=SEED)
model = als.fit(train)

pred = model.transform(test)
n_cold = pred.filter(F.isnan("prediction")).count()          # utilisateurs / films inconnus
pred = clip(fill_missing(pred, gm))                          # repli : moyenne globale
metrics = evaluate(pred)
metrics["cold_rows"] = n_cold
print("ALS", a.__dict__, metrics)

model.write().overwrite().save(f"{MODELS}/als/{a.version}")
save_predictions(pred, "als")
save_metadata(spark, "als", a.version, {"params": a.__dict__, "metrics": metrics, "global_mean": gm,
              "train_rows": train.count(), "train_max_rating_ts": train.agg(F.max("rating_ts")).first()[0],
              "trained_at": datetime.datetime.now().isoformat(timespec="seconds")})
spark.stop()
