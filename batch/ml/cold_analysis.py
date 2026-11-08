"""Analyse Colleague 3 : RMSE/MAE of ALS on cold vs known pairs.
A prediction equal to the global mean = fallback (cold start).
  scripts/spark_submit.sh batch/ml/cold_analysis.py"""
from pyspark.sql import functions as F
from ml_common import PRED, get_spark, load_metadata

spark = get_spark("cold_analysis")
gm = load_metadata(spark, "als", "v1")["global_mean"]

pred = (spark.read.parquet(f"{PRED}/als")
        .withColumn("cold", (F.abs(F.col("prediction") - F.lit(gm)) < 1e-9).cast("string")))
rows = []
for label in ["true", "false"]:
    d = pred.filter(F.col("cold") == label)
    m = (d.agg(F.sqrt(F.avg(F.pow(F.col("rating") - F.col("prediction"), 2))).alias("rmse"),
               F.avg(F.abs(F.col("rating") - F.col("prediction"))).alias("mae"),
               F.count("*").alias("n")).first())
    rows.append(("cold start (fallback = global average)" if label == "true" else "known pairs (actual ALS)", m))

print(f"Global average used as fallback: {gm}")
print(f"{'subset':40s} {'RMSE':>7s} {'MAE':>7s} {'n':>10s}")
for label, m in rows:
    print(f"{label:40s} {m['rmse']:7.4f} {m['mae']:7.4f} {m['n']:>10,}")
print("Reminder to compare: baseline_film has RMSE 1.0301 / MAE 0.7856 on the same 496,801 test lines.")
spark.stop()
