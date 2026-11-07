"""Diagnostic DNS : résolution JVM vs Python, pour comprendre UnknownHostException executors."""
import socket
print("PYHON glibc:", socket.gethostbyname("namenode"))
print("PYHON kafka:", socket.gethostbyname("kafka"))
sc = socket.socket  # no-op
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[1]").appName("dnstest").getOrCreate()
jvm = spark._sc._jvm
for h in ["namenode", "kafka", "datanode1"]:
    try:
        jvm.java.net.InetAddress.getByName(h)
        print(f"JVM {h}: OK")
    except Exception as e:
        print(f"JVM {h}: FAIL {type(e).__name__} {e.getMessage()}")
spark.stop()
