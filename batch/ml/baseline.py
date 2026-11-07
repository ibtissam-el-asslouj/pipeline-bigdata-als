"""Étudiant 1 - Références simples : moyenne globale, puis moyenne par film."""
from pyspark.sql import functions as F
from ml_common import get_spark, load_train, load_test, global_mean, evaluate, save_predictions

spark = get_spark("baseline")
train, test = load_train(spark), load_test(spark)
gm = global_mean(train)
movie_mean = train.groupBy("movie_id").agg(F.avg("rating").alias("m_mean"))

p_global = test.withColumn("prediction", F.lit(gm))
p_film = (test.join(movie_mean, "movie_id", "left")
          .withColumn("prediction", F.coalesce(F.col("m_mean"), F.lit(gm))).drop("m_mean"))

for name, p in [("baseline_global", p_global), ("baseline_film", p_film)]:
    print(name, evaluate(p))
    save_predictions(p, name)
spark.stop()
