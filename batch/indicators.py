"""Premiers indicateurs sur l'historique archive dans HDFS (Spark SQL).

TODO (etudiant 4) : completer les requetes et enregistrer les resultats pour le rapport.
"""

import os

from pyspark.sql import SparkSession

NAMENODE = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000")
RATINGS = NAMENODE + os.getenv("HDFS_RAW_RATINGS_PATH", "/data/raw/ratings")


def main():
    spark = SparkSession.builder.appName("indicators").getOrCreate()
    ratings = spark.read.parquet(RATINGS).dropDuplicates(["user_id", "movie_id", "rating_ts"])
    ratings.createOrReplaceTempView("ratings")

    spark.sql("""
        SELECT COUNT(*) AS nb_notes,
               COUNT(DISTINCT user_id) AS nb_users,
               COUNT(DISTINCT movie_id) AS nb_movies
        FROM ratings
    """).show()
    # TODO : sparsite, distribution des notes, films les plus notes / mieux notes (minimum de notes),
    #        activite par mois, notes par utilisateur, controle qualite


if __name__ == "__main__":
    main()
