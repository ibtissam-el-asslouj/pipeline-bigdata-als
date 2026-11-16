"""Étudiant 3 - Variables explicatives, calculées sur l'ENTRAÎNEMENT uniquement (pas de fuite d'information).
Variables : moyenne et nombre de notes de l'utilisateur et du film, année de la note.
Sur les lignes d'entraînement, la note de la ligne est retirée du calcul (leave-one-out)."""
from pyspark.sql import functions as F

FEATURES = ["u_mean", "u_cnt", "m_mean", "m_cnt", "year"]


def compute_stats(train):
    gm = float(train.agg(F.avg("rating")).first()[0])
    u = train.groupBy("user_id").agg(F.sum("rating").alias("u_sum"), F.count("*").alias("u_n"))
    m = train.groupBy("movie_id").agg(F.sum("rating").alias("m_sum"), F.count("*").alias("m_n"))
    return gm, u, m


def add_features(df, gm, u, m, loo=False):
    df = df.join(u, "user_id", "left").join(m, "movie_id", "left")
    us, un = F.coalesce("u_sum", F.lit(0.0)), F.coalesce("u_n", F.lit(0)).cast("double")
    ms, mn = F.coalesce("m_sum", F.lit(0.0)), F.coalesce("m_n", F.lit(0)).cast("double")
    if loo:                                              # retire la note de la ligne elle-même
        us, un = us - F.col("rating"), un - 1.0
        ms, mn = ms - F.col("rating"), mn - 1.0
    return (df.withColumn("u_cnt", un).withColumn("m_cnt", mn)
              .withColumn("u_mean", F.when(un > 0, us / un).otherwise(F.lit(gm)))
              .withColumn("m_mean", F.when(mn > 0, ms / mn).otherwise(F.lit(gm)))
              .withColumn("year", F.year(F.from_unixtime("rating_ts")).cast("double"))
              .select("user_id", "movie_id", "rating", "rating_ts", *FEATURES))


def save_stats(spark, gm, u, m, path):
    u.write.mode("overwrite").parquet(f"{path}/u")
    m.write.mode("overwrite").parquet(f"{path}/m")
    spark.createDataFrame([(gm,)], ["gm"]).write.mode("overwrite").parquet(f"{path}/gm")


def load_stats(spark, path):
    return (spark.read.parquet(f"{path}/gm").first()["gm"],
            spark.read.parquet(f"{path}/u"), spark.read.parquet(f"{path}/m"))
