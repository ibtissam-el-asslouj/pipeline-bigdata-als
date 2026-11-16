"""Contrat commun de la semaine 3 (propriétaire : étudiant 4).
Tous les scripts importent ce module : mêmes chemins, mêmes colonnes, même métrique."""
import json, os
from pyspark.sql import SparkSession, functions as F

HDFS = os.getenv("HDFS_URL", "hdfs://namenode:8020")
DOCS = os.getenv("DOCS_DIR", "/workspace/docs")
TRAIN = f"{HDFS}/data/ml/train"
TEST = f"{HDFS}/data/ml/test"
PRED = f"{HDFS}/data/ml/pred"          # une sous-dossier par modèle : user_id, movie_id, rating, prediction
MODELS = f"{HDFS}/models"              # /models/<technique>/<version>
SEED = 42


def get_spark(name):
    spark = SparkSession.builder.appName(name).config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def load_train(spark):
    return spark.read.parquet(TRAIN)


def load_test(spark):
    return spark.read.parquet(TEST)


def global_mean(train):
    return float(train.agg(F.avg("rating")).first()[0])


def clip(df, col="prediction"):
    """Ramène les prédictions dans l'échelle MovieLens [0.5, 5.0]."""
    return df.withColumn(col, F.least(F.greatest(F.col(col).cast("double"), F.lit(0.5)), F.lit(5.0)))


def evaluate(pred_df, label="rating", pred="prediction"):
    """RMSE et MAE. Aucune prédiction nulle ou NaN ne doit rester (utiliser global_mean en repli)."""
    r = pred_df.agg(
        F.sqrt(F.avg(F.pow(F.col(label) - F.col(pred), 2))).alias("rmse"),
        F.avg(F.abs(F.col(label) - F.col(pred))).alias("mae"),
        F.count("*").alias("n")).first()
    return {"rmse": round(r["rmse"], 4), "mae": round(r["mae"], 4), "n": r["n"]}


def save_predictions(pred_df, name):
    pred_df.select("user_id", "movie_id", "rating", "prediction").write.mode("overwrite").parquet(f"{PRED}/{name}")


def save_metadata(spark, tech, version, meta):
    meta = {**meta, "technique": tech, "version": version}
    (spark.createDataFrame([(json.dumps(meta, ensure_ascii=False),)], ["json"])
        .coalesce(1).write.mode("overwrite").text(f"{MODELS}/{tech}/{version}_meta"))


def load_metadata(spark, tech, version):
    return json.loads(spark.read.text(f"{MODELS}/{tech}/{version}_meta").first()[0])


def fill_missing(df, value, col="prediction"):
    """Repli (utilisateur ou film inconnu) : remplace null et NaN par `value`."""
    return df.withColumn(col, F.when(F.col(col).isNull() | F.isnan(F.col(col)), F.lit(value)).otherwise(F.col(col)))
