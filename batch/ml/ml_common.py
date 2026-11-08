# Contrat commun de la semaine 3 : constantes, session Spark, metriques, sauvegarde.
# Tous les scripts ML passent par ici : noms de chemins uniques, metriques uniques.
# (Ce fichier est le point de coordination entre les membres : ne pas le changer
#  sans prevenir, sinon les resultats ne sont plus comparables.)
import os
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:9000"
TRAIN = f"{HDFS}/data/ml/train"
TEST = f"{HDFS}/data/ml/test"
PRED = f"{HDFS}/data/ml/pred"     # /data/ml/pred/<nom> : predictions de chaque modele
MODELS = f"{HDFS}/models"         # /models/<technique>/<version> (+ _meta : params + metriques)

GRAINE = 42


def get_spark(nom):
    """Session Spark qui tourne sur le cluster (le master est fixe par spark_submit.sh)."""
    spark = SparkSession.builder.appName(nom).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def evaluate(preds, colonne_prediction="prediction"):
    """RMSE et MAE d'un DataFrame (user_id, movie_id, rating, prediction)."""
    r = preds.select(
        F.sqrt(F.avg((F.col("rating") - F.col(colonne_prediction)) ** 2)).alias("rmse"),
        F.avg(F.abs(F.col("rating") - F.col(colonne_prediction))).alias("mae"),
    ).first()
    return r["rmse"], r["mae"]


def save_model(model, spark, technique, version, params, rmse, mae, nb_notes):
    """Sauvegarde le modele dans HDFS avec sa fiche (_meta) : parametres et metriques."""
    model.write().overwrite().save(f"{MODELS}/{technique}/{version}")
    meta = [(f"{k} = {v}") for k, v in params.items()]
    meta += [f"rmse = {rmse:.4f}", f"mae = {mae:.4f}", f"nb_notes_train = {nb_notes}"]
    df = spark.createDataFrame([(l,) for l in meta], ["meta"])
    df.write.mode("overwrite").csv(f"{MODELS}/{technique}/{version}_meta")


def save_doc(nom_fichier, lignes):
    """Ecrit un document markdown dans /tmp du conteneur (puis on le recupere avec
    docker cp vers docs/ : le depot est monte en lecture seule dans Spark)."""
    chemin = f"/tmp/{nom_fichier}"
    with open(chemin, "w", encoding="utf-8") as f:
        f.write("\n".join(lignes) + "\n")
    print(f"[doc] ecrit dans le conteneur : {chemin} (docker cp spark-master:{chemin} docs/{nom_fichier})")
