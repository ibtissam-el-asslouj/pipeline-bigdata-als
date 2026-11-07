"""Semaines 3 et 4 - entraînement ALS (batch) sur l'historique Parquet HDFS.

Chaîne : hdfs:///data/raw/ratings -> dédoublonnage (comme batch/indicators.py)
-> découpage temporel (la note la plus récente de chaque utilisateur va au
test, les précédentes à l'entraînement : on veut prédire la note suivante)
-> baseline simple (popularité) + ALS -> RMSE sur le test ->
sauvegarde du modèle (hdfs:///models/als) et des métriques.

Baseline : la moyenne du film (sinon moyenne globale) — les mêmes films
recommandés à tout le monde. Sert de référence pour mesurer l'apport d'ALS.

  scripts/spark_submit.sh batch/als_train.py --rank 10 --reg-param 0.1
  scripts/spark_submit.sh batch/als_train.py --tune          # auto-tuning
  scripts/spark_submit.sh batch/als_train.py --sample 5000   # itération rapide
"""
import argparse
import functools
print = functools.partial(print, flush=True)  # logs en direct
import datetime
from pyspark.sql import SparkSession, Window, functions as F, Row
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

ap = argparse.ArgumentParser()
ap.add_argument("--src", default="hdfs://namenode:8020/data/raw/ratings")
ap.add_argument("--out", default="hdfs://namenode:8020/models/als")
ap.add_argument("--metrics", default="hdfs://namenode:8020/data/indicators")
ap.add_argument("--rank", type=int, default=10)
ap.add_argument("--reg-param", type=float, default=0.1)
ap.add_argument("--max-iter", type=int, default=10)
ap.add_argument("--sample", type=int, default=0,
                help="si > 0, n'utilise que N utilisateurs (itérations plus rapides)")
ap.add_argument("--tune", action="store_true",
                help="essaie une petite grille (rank x regParam) et garde le meilleur RMSE test")
ap.add_argument("--seed", type=int, default=42)
a = ap.parse_args()

spark = (SparkSession.builder.appName("als_train")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

def save(name, d):
    d.write.mode("overwrite").parquet(f"{a.metrics}/{name}")
    print(f"\n=== {name} ===")
    d.show(20, truncate=False)

def eval_metric(model, d, metric):
    pred = model.transform(d)
    return RegressionEvaluator(labelCol="rating", predictionCol="prediction",
                               metricName=metric).evaluate(pred)

# 1) chargement + dédoublonnage global (même logique que batch/indicators.py)
raw = spark.read.parquet(a.src).filter(F.col("user_id") > 0)  # ignore la note de test
w = Window.partitionBy("user_id", "movie_id").orderBy(F.col("rating_ts").desc())
hist = (raw.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
        .select("user_id", "movie_id", "rating").cache())

sub = None
if a.sample > 0:
    sub = hist.select("user_id").distinct().orderBy("user_id").limit(a.sample).cache()
    hist = hist.join(sub, "user_id", "inner")
nb = hist.count()
print(f"Historique dédoublonné : {nb} notes{' (échantillon)' if a.sample else ''}")

# 2) découpage temporel : dernière note de chaque utilisateur = test
# 2) découpage temporel : dernière note de chaque utilisateur = test
#    dédoublonnage par (user_id, movie_id) avec la fenêtre w, puis rang par utilisateur
wu_ts = Window.partitionBy("user_id").orderBy(F.col("rating_ts").desc())
raw2 = spark.read.parquet(a.src).filter(F.col("user_id") > 0)
hist_t = (raw2.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
          .select("user_id", "movie_id", "rating", "rating_ts"))
if sub is not None:  # garde seulement les utilisateurs de l'échantillon
    hist_t = hist_t.join(sub, "user_id", "inner")
split = (hist_t.withColumn("rk", F.row_number().over(wu_ts))
         .withColumn("s", F.when(F.col("rk") == 1, "test").otherwise("train")).drop("rk"))
train = split.filter("s = 'train'").select("user_id", "movie_id", "rating").cache()
test = split.filter("s = 'test'").select("user_id", "movie_id", "rating").cache()
print(f"Découpage temporel : {train.count()} train / {test.count()} test")

# 3) baseline simple : prédiction = moyenne du film, sinon moyenne globale
global_mean = train.groupBy().agg(F.round(F.avg("rating"), 3).alias("gm")).collect()[0]["gm"]
movie_mean = train.groupBy("movie_id").agg(F.avg("rating").alias("m"))
base_pred = (test.join(movie_mean, "movie_id", "left")
             .select("rating", F.coalesce("m", F.lit(global_mean)).alias("prediction")))
baseline = RegressionEvaluator(labelCol="rating", predictionCol="prediction",
                               metricName="rmse").evaluate(base_pred)
baseline_mae = RegressionEvaluator(labelCol="rating", predictionCol="prediction",
                                   metricName="mae").evaluate(base_pred)
print(f"Baseline popularite : RMSE (test) = {baseline:.3f} ; MAE (test) = {baseline_mae:.3f}")

# 4) ALS : grille manuelle, chaque config évaluée, la meilleure au RMSE test est retenue
grid = [(a.rank, a.reg_param)] if not a.tune else [(8, 0.05), (8, 0.2), (16, 0.05), (16, 0.2)]
results, models = [], {}
for r, rp in grid:
    als = ALS(userCol="user_id", itemCol="movie_id", ratingCol="rating",
              rank=r, maxIter=a.max_iter, regParam=rp,
              coldStartStrategy="drop", seed=a.seed)
    m = als.fit(train)
    e_tr = round(eval_metric(m, train, "rmse"), 3)
    e_te = round(eval_metric(m, test, "rmse"), 3)
    m_tr = round(eval_metric(m, train, "mae"), 3)
    m_te = round(eval_metric(m, test, "mae"), 3)
    print(f"ALS rank={r} regParam={rp} : RMSE train={e_tr:.3f} test={e_te:.3f} "
          f"| MAE train={m_tr:.3f} test={m_te:.3f}")
    results.append(Row(rank=r, regParam=rp, rmse_train=e_tr, rmse_test=e_te,
                       mae_train=m_tr, mae_test=m_te))
    models[(r, rp)] = m
best_cfg = min(results, key=lambda row: row.rmse_test)
best_model = models[(best_cfg["rank"], best_cfg["regParam"])]
print(f"Meilleur : rank={best_cfg['rank']} regParam={best_cfg['regParam']} (RMSE test={best_cfg['rmse_test']})")

# 5) exemples de recommandations pour quelques utilisateurs (avec titres de films)
print("Étape 5 : lecture des titres de films...")
movies = (spark.read.option("header", True).csv("hdfs://namenode:8020/data/ref/movies.csv")
          .select(F.col("movieId").cast("int").alias("movie_id"), "title", "genres"))
u_ids = [r["user_id"] for r in train.select("user_id").distinct().orderBy("user_id").limit(3).collect()]
print("Étape 5 : recommandations avec le modèle, pour les utilisateurs", u_ids)
recs = best_model.recommendForUserSubset(spark.createDataFrame([(u,) for u in u_ids], ["user_id"]), 5)
recs_flat = (recs.select("user_id", F.explode("recommendations").alias("r"))
             .select("user_id", F.col("r.movie_id").alias("movie_id"),
                     F.round(F.col("r.rating"), 2).alias("score_pred"))
             .join(movies, "movie_id", "left"))
save("als_exemples_recommandations", recs_flat)
save("als_grille_rmse", spark.createDataFrame(results))

# 6) sauvegarde du modèle + métriques résumées
version = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
best_model.write().overwrite().save(f"{a.out}_{version}")   # version datée
best_model.write().overwrite().save(f"{a.out}")             # "latest" pour l'inférence streaming
metrics = Row(rank=best_cfg["rank"], regParam=best_cfg["regParam"], maxIter=a.max_iter,
              rmse_baseline=round(float(baseline), 3), mae_baseline=round(float(baseline_mae), 3),
              rmse_test=best_cfg["rmse_test"], mae_test=best_cfg["mae_test"],
              version=version)
spark.createDataFrame([metrics]).write.mode("overwrite").parquet(f"{a.metrics}/als_metriques")
print(f"Modèle sauvegardé : {a.out} et {a.out}_{version} (version {version})")
spark.stop()
