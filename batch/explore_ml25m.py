"""Étude du jeu MovieLens 25M (ratings.csv dans HDFS) -> docs/exploration_donnees.md.
Lancer : scripts/spark_submit.sh batch/explore_ml25m.py
"""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("explore_ml25m").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
R = (spark.read.option("header", True).option("inferSchema", True)
     .csv("hdfs://namenode:8020/data/ref/ratings.csv").cache())
M = spark.read.option("header", True).csv("hdfs://namenode:8020/data/ref/movies.csv")

g = R.agg(
    F.count("*").alias("n"), F.countDistinct("userId").alias("users"),
    F.countDistinct("movieId").alias("movies"),
    F.min("timestamp").alias("tmin"), F.max("timestamp").alias("tmax"),
    F.min("rating").alias("rmin"), F.max("rating").alias("rmax"),
    F.sum(F.when((F.col("rating") < 0.5) | (F.col("rating") > 5.0), 1).otherwise(0)).alias("hors_intervalle"),
    F.sum(F.when(F.col("timestamp").isNull(), 1).otherwise(0)).alias("ts_nuls"),
).first()
doublons = g["n"] - R.dropDuplicates(["userId", "movieId"]).count()
total_films = M.count()
sparsity = 1 - g["n"] / (g["users"] * g["movies"])

dist = {r["rating"]: r["count"] for r in R.groupBy("rating").count().collect()}
per_user = R.groupBy("userId").count()
u = per_user.agg(F.min("count"), F.max("count")).first()
med = per_user.approxQuantile("count", [0.5], 0.01)[0]
d = lambda ts: spark.range(1).select(F.from_unixtime(F.lit(ts), "dd/MM/yyyy")).first()[0]

lines = ["# Étude du jeu de données MovieLens 25M", "",
         "Source : GroupLens (usage de recherche uniquement, pas de redistribution).", "",
         "## Volumétrie", "", "| Indicateur | Valeur |", "|---|---|",
         f"| Nombre de notes | {g['n']:,} |", f"| Utilisateurs distincts | {g['users']:,} |",
         f"| Films notés | {g['movies']:,} ({total_films:,} dans movies.csv) |",
         f"| Période | {d(g['tmin'])} -> {d(g['tmax'])} |",
         f"| Échelle | {g['rmin']} à {g['rmax']} |", "",
         "## Qualité", "", "| Contrôle | Résultat |", "|---|---|",
         f"| Doublons (utilisateur, film) | {doublons} |",
         f"| Notes hors [0.5, 5.0] | {g['hors_intervalle']} |",
         f"| Horodatages nuls | {g['ts_nuls']} |", "",
         "## Constats", "",
         f"- Sparsité : {sparsity*100:.2f} % (matrice utilisateur x film presque vide) -> justifie ALS.",
         "- Distribution des notes :"]
for k in sorted(dist):
    lines.append(f"  - {k} : {dist[k]:,} ({dist[k]/g['n']*100:.1f} %)")
lines += [f"- Activité par utilisateur : min {u[0]}, médiane ≈ {med:.0f}, max {u[1]:,}.",
          "- Le filtre anti-doublons du code semaine 2 reste nécessaire (rejeu relancé, snapshot Debezium rejoué).",
          "- Découpage entraînement/test : par date de coupure sur `timestamp` (jamais le futur pour prédire le passé).", ""]
open("/workspace/docs/exploration_donnees.md", "w", encoding="utf-8").write("\n".join(lines))
print("\n".join(lines))
spark.stop()
