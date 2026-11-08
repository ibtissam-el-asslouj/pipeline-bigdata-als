# Archive les notes de Kafka dans HDFS en Parquet (Spark Structured Streaming).
#   scripts/spark_submit.sh batch/ml/...             <- soumission classique
#   WITH_KAFKA=1 scripts/spark_submit.sh streaming/archive_ratings.py
#
# - Lit le topic movielens.public.ratings (enveloppe Debezium, cf. docs/format_messages.md)
# - Garde les operations "c" (insertion) et "r" (snapshot)
# - Enleve les doublons de chaque micro-lot (meme couple utilisateur-film)
# - Ecrit en Parquet dans /data/raw/ratings, range par date d'ingestion
# - Checkpoint dans /checkpoints/ratings_raw : si le job s'arrete, il reprend
#   la ou il en etait (aucune note perdue ni comptee deux fois)
#
# Le job s'arrete tout seul quand il a tout traite (trigger availableNow) :
# on le relance apres chaque rejeu, il ne traite que les nouveaux messages.
import argparse
from pyspark.sql import SparkSession, functions as F, types as T

HDFS = "hdfs://namenode:9000"
TOPIC = "movielens.public.ratings"

# enveloppe Debezium : seuls payload.after et payload.op nous interessent
envelope = T.StructType([
    T.StructField("payload", T.StructType([
        T.StructField("after", T.StructType([
            T.StructField("user_id", T.IntegerType()),
            T.StructField("movie_id", T.IntegerType()),
            T.StructField("rating", T.DoubleType()),
            T.StructField("rating_ts", T.LongType()),
        ])),
        T.StructField("op", T.StringType()),
    ])),
])

ap = argparse.ArgumentParser()
ap.add_argument("--kafka", default="kafka:9092")
a = ap.parse_args()

spark = (SparkSession.builder.appName("archive_ratings").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", a.kafka)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .load())

events = (raw.select(F.from_json(F.col("value").cast("string"), envelope).alias("m"))
          .select("m.payload.after", "m.payload.op")
          .where(F.col("op").isin("c", "r"))
          .select("after.*")
          .dropDuplicates(["user_id", "movie_id"])
          .withColumn("ingest_date", F.date_format(F.current_timestamp(), "yyyy-MM-dd")))

query = (events.writeStream.format("parquet")
         .option("path", f"{HDFS}/data/raw/ratings")
         .option("checkpointLocation", f"{HDFS}/checkpoints/ratings_raw")
         .partitionBy("ingest_date")
         .outputMode("append")
         .trigger(availableNow=True)
         .start())

query.awaitTermination()

# resume pour la capture / le rapport
arch = spark.read.parquet(f"{HDFS}/data/raw/ratings")
print(f"Notes archivees au total : {arch.count()}")
print(f"Utilisateurs distincts : {arch.select('user_id').distinct().count()}")
print(f"Films distincts : {arch.select('movie_id').distinct().count()}")
spark.stop()
