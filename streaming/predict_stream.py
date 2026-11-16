"""Étudiant 1 - Voie chaude : Kafka -> prédiction (modèle chargé UNE fois au démarrage) -> base de restitution.
  scripts/run_predict.sh --model linear --version v1
Le modèle est chargé avant le démarrage du flux. Chaque micro-lot est prédit puis écrit en base ;
le checkpoint HDFS permet la reprise après un arrêt."""
import argparse, os, sys
from pyspark.sql import SparkSession, functions as F, types as T

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "batch", "ml"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ml_common import MODELS, clip, fill_missing, load_metadata          # noqa: E402
from features import add_features, load_stats                             # noqa: E402

SCHEMA = T.StructType([T.StructField("payload", T.StructType([
    T.StructField("op", T.StringType()),
    T.StructField("after", T.StructType([
        T.StructField("id", T.IntegerType()), T.StructField("user_id", T.IntegerType()),
        T.StructField("movie_id", T.IntegerType()), T.StructField("rating", T.DoubleType()),
        T.StructField("rating_ts", T.LongType())])),
]))])
KEYS = ["user_id", "movie_id", "rating_ts"]


def load_predictor(spark, model_name, version):
    """Charge le modèle et ses préparations une seule fois. Renvoie une fonction (DataFrame -> prédictions)."""
    if model_name == "als":
        from pyspark.ml.recommendation import ALSModel
        model = ALSModel.load(f"{MODELS}/als/{version}")
        model.setColdStartStrategy("nan")
        gm = load_metadata(spark, "als", version)["global_mean"]
        return lambda b: model.transform(b.select(*KEYS, "rating")), gm
    from pyspark.ml import PipelineModel
    model = PipelineModel.load(f"{MODELS}/{model_name}/{version}")
    gm, u, m = load_stats(spark, f"{MODELS}/{model_name}/{version}_stats")
    u, m = u.cache(), m.cache()
    return lambda b: model.transform(add_features(b.select(*KEYS, "rating"), gm, u, m)), gm


def make_process(predict, gm, model_name, version, sink):
    def process(batch_df, batch_id):
        b = batch_df.dropDuplicates(KEYS).cache()
        p = predict(b).select(*KEYS, "prediction")
        p = clip(fill_missing(p, gm))                       # repli : utilisateur / film inconnu -> moyenne
        out = (b.select(*KEYS, "rating", "kafka_ts").join(p, KEYS)
                .withColumn("model_version", F.lit(f"{model_name}-{version}"))
                .withColumn("predicted_at", F.current_timestamp()))
        out = out.cache()
        sink(out, batch_id)
        out.unpersist(); b.unpersist()
    return process


def read_events(spark, bootstrap, topic, start="latest"):
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic).option("startingOffsets", start)
           .option("failOnDataLoss", "false").load())
    return (raw.select(F.col("timestamp").alias("kafka_ts"),
                       F.from_json(F.col("value").cast("string"), SCHEMA).alias("v"))
            .select("kafka_ts", F.col("v.payload.op").alias("op"), "v.payload.after.*")
            .filter(F.col("op").isin("c", "r") & (F.col("user_id") > 0)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--model", choices=["linear", "gbt", "als"], default="linear")
    ap.add_argument("--version", default="v1")
    ap.add_argument("--topic", default="movielens.public.ratings")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--checkpoint", default="hdfs://namenode:8020/checkpoints/predictions")
    ap.add_argument("--start", choices=["latest", "earliest"], default="latest",
                    help="1er démarrage seulement : latest = nouveaux événements, earliest = tout l'historique Kafka")
    ap.add_argument("--interval", default="5 seconds")
    ap.add_argument("--sink", choices=["postgres", "console"], default="postgres")
    ap.add_argument("--once", action="store_true", help="traite l'existant puis s'arrête")
    a = ap.parse_args()

    spark = SparkSession.builder.appName("predict_stream").config("spark.sql.shuffle.partitions", "4").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    predict, gm = load_predictor(spark, a.model, a.version)           # 1) modèle chargé au démarrage
    if a.sink == "postgres":
        from serving_sink import write_predictions as sink
    else:
        sink = lambda df, i: df.show(10, truncate=False)               # noqa: E731
    w = (read_events(spark, a.bootstrap, a.topic, a.start).writeStream
         .foreachBatch(make_process(predict, gm, a.model, a.version, sink))
         .option("checkpointLocation", a.checkpoint))
    w = w.trigger(availableNow=True) if a.once else w.trigger(processingTime=a.interval)
    w.start().awaitTermination()


if __name__ == "__main__":
    main()
