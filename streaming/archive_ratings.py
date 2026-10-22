"""Archive les notes Kafka dans HDFS (Parquet) avec checkpoint.

Squelette : a adapter au format reel des messages (voir docs/format_messages.md).
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RATINGS", "TODO")
NAMENODE = os.getenv("HDFS_NAMENODE_URL", "hdfs://namenode:9000")
OUT = NAMENODE + os.getenv("HDFS_RAW_RATINGS_PATH", "/data/raw/ratings")
CHK = NAMENODE + os.getenv("HDFS_CHECKPOINT_PATH", "/checkpoints") + "/ratings"

# TODO : adapter les noms de colonnes a votre table et au format Debezium retenu
rating_schema = StructType([
    StructField("user_id", IntegerType()),
    StructField("movie_id", IntegerType()),
    StructField("rating", DoubleType()),
    StructField("rating_ts", LongType()),
])
envelope = StructType([
    StructField("after", rating_schema),
    StructField("op", StringType()),
])


def main():
    spark = SparkSession.builder.appName("archive_ratings").getOrCreate()
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .load())
    ratings = (raw.select(from_json(col("value").cast("string"), envelope).alias("m"))
               .select("m.after.*")
               .where(col("user_id").isNotNull())
               .withColumn("rated_at", to_timestamp(col("rating_ts"))))
    query = (ratings.writeStream.format("parquet")
             .option("path", OUT)
             .option("checkpointLocation", CHK)
             .trigger(processingTime="30 seconds")
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
