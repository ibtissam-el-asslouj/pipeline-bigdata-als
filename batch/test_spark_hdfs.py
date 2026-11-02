"""Test semaine 1 : un job Spark soumis au cluster lit un fichier dans HDFS."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test_hdfs").getOrCreate()
n = spark.read.text("hdfs://namenode:8020/data/ref/test.txt").count()
print(f"Nombre de lignes lues dans HDFS : {n}")
spark.stop()
