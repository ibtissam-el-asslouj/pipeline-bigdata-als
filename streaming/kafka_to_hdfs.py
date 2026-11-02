"""Semaine 2 - Structured Streaming : Kafka (Debezium) -> HDFS (Parquet, voie froide).

Lit le topic movielens.public.ratings, extrait la note de l'enveloppe Debezium (payload.after),
supprime les doublons du micro-lot et archive en Parquet partitionné par date d'ingestion.
Checkpoint HDFS : la reprise après arrêt repart des offsets déjà traités.

  --once : traite tout ce qui est disponible puis s'arrête (démo / tests)
"""
import argparse
from pyspark.sql import SparkSession, functions as F, types as T

ap = argparse.ArgumentParser()
ap.add_argument("--topic", default="movielens.public.ratings")
ap.add_argument("--bootstrap", default="kafka:9092")
ap.add_argument("--out", default="hdfs://namenode:8020/data/raw/ratings")
ap.add_argument("--checkpoint", default="hdfs://namenode:8020/checkpoints/ratings_raw")
ap.add_argument("--interval", default="30 seconds")
ap.add_argument("--once", action="store_true")
a = ap.parse_args()

spark = (SparkSession.builder.appName("kafka_to_hdfs")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Contrat : docs/format_messages.md
schema = T.StructType([T.StructField("payload", T.StructType([
    T.StructField("op", T.StringType()),
    T.StructField("after", T.StructType([
        T.StructField("id", T.IntegerType()),
        T.StructField("user_id", T.IntegerType()),
        T.StructField("movie_id", T.IntegerType()),
        T.StructField("rating", T.DoubleType()),
        T.StructField("rating_ts", T.LongType()),
    ])),
]))])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", a.bootstrap)
       .option("subscribe", a.topic)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

ratings = (raw
           .select(F.col("timestamp").alias("kafka_ts"),
                   F.from_json(F.col("value").cast("string"), schema).alias("v"))
           .select("kafka_ts", F.col("v.payload.op").alias("op"), "v.payload.after.*")
           .filter(F.col("op").isin("c", "r") & F.col("user_id").isNotNull())  # création / snapshot
           .withColumn("rating_dt", F.to_timestamp(F.from_unixtime("rating_ts")))
           .withColumn("ingest_date", F.to_date("kafka_ts")))

def write_batch(df, batch_id):
    # anti-doublons du micro-lot ; le dédoublonnage global est refait à la lecture (batch/indicators.py)
    out = df.dropDuplicates(["user_id", "movie_id", "rating_ts"]).drop("op")
    n = out.count()
    if n:
        out.write.mode("append").partitionBy("ingest_date").parquet(a.out)
    print(f"[batch {batch_id}] {n} notes archivées dans {a.out}", flush=True)

w = (ratings.writeStream.foreachBatch(write_batch)
     .option("checkpointLocation", a.checkpoint))
w = w.trigger(availableNow=True) if a.once else w.trigger(processingTime=a.interval)
w.start().awaitTermination()
