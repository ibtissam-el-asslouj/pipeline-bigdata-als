# Variables (features) pour la regression : statistiques calculees SUR L'ENTRAINEMENT
# SEULEMENT, avec retrait de la note de la ligne (leave-one-out) pour les lignes
# d'entrainement : sinon le modele "triche" en voyant la note qu'il doit predire.
#
# Variables pour chaque note (user_id, movie_id) :
#   - moyenne et nombre de notes de l'utilisateur
#   - moyenne et nombre de notes du film
#   - annee de la note (tendance temporelle)
# Les stats sont sauvegardees avec le modele (_stats) : la semaine 4, le job de
# streaming recalculera les memes variables sur les nouvelles notes.
from pyspark.sql import functions as F

# ordre des variables : REFERENCE pour tous les scripts (l'ordre du VectorAssembler
# doit etre le meme a l'entrainement et a l'inference, sinon les predictions sont fausses)
VARIABLES = ["user_mean", "movie_mean", "user_count", "movie_count", "annee"]


def calculer_stats_train(train):
    """Moyennes et nombres de notes par utilisateur et par film (sur l'entrainement)."""
    stats_users = train.groupBy("user_id").agg(
        F.avg("rating").alias("user_mean"), F.count("*").alias("user_count"))
    stats_films = train.groupBy("movie_id").agg(
        F.avg("rating").alias("movie_mean"), F.count("*").alias("movie_count"))
    return stats_users, stats_films


def construire_features(notes, stats_users, stats_films, entrainement):
    """Ajoute les variables aux notes. Si entrainement=True, les moyennes sont
    recalculees sans la note de la ligne (leave-one-out) : pas de fuite."""
    df = notes.join(stats_users, "user_id", "left").join(stats_films, "movie_id", "left")

    if entrainement:
        # (somme - note) / (nb - 1) = moyenne des AUTRES notes de l'utilisateur / du film
        df = (df.withColumn("user_sum", F.col("user_mean") * F.col("user_count"))
                .withColumn("movie_sum", F.col("movie_mean") * F.col("movie_count"))
                .withColumn("user_mean", F.when(F.col("user_count") > 1,
                            (F.col("user_sum") - F.col("rating")) / (F.col("user_count") - 1))
                            .otherwise(F.lit(None)))
                .withColumn("movie_mean", F.when(F.col("movie_count") > 1,
                            (F.col("movie_sum") - F.col("rating")) / (F.col("movie_count") - 1))
                            .otherwise(F.lit(None)))
                .drop("user_sum", "movie_sum"))

    df = (df.withColumn("user_count", F.col("user_count").cast("double"))
            .withColumn("movie_count", F.col("movie_count").cast("double"))
            .withColumn("annee", F.year(F.from_unixtime("rating_ts")))
            .fillna({"user_mean": 3.5, "movie_mean": 3.5,
                     "user_count": 0.0, "movie_count": 0.0}))
    return df
