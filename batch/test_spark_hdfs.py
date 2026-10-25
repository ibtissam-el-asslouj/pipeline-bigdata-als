from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test_hdfs").getOrCreate()
df = spark.read.text("hdfs://namenode:9000/data/ref/test.txt")
print("Nombre de lignes lues dans HDFS :", df.count())
spark.stop()
