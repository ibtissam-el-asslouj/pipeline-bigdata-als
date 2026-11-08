# Reglage (tuning) d'ALS : grille de parametres, tableau des essais, meilleur reglage.
#   scripts/spark_submit.sh batch/ml/tune_als.py --small          (grille reduite, rapide)
#   scripts/spark_submit.sh batch/ml/tune_als.py                  (grille complete, long)
#
# Pour chaque combinaison (rank, regParam) : entraînement + RMSE/MAE sur le test.
# Le meilleur reglage est sauvegarde /models/als/tuned, ses predictions /data/ml/pred/als_tuned.
import argparse
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from ml_common import TRAIN, TEST, PRED, MODELS, evaluate, get_spark, save_doc

ap = argparse.ArgumentParser()
ap.add_argument("--sample-pct", type=int, default=100)
ap.add_argument("--small", action="store_true", help="grille reduite (2x2) pour aller vite")
a = ap.parse_args()

grille = [(8, 0.05), (8, 0.3), (16, 0.05), (16, 0.3)] if a.small else \
         [(8, 0.05), (8, 0.1), (8, 0.3), (16, 0.05), (16, 0.1), (16, 0.3),
          (32, 0.05), (32, 0.1), (32, 0.3)]

spark = get_spark("tune_als")
train = spark.read.parquet(TRAIN)
test = spark.read.parquet(TEST)
if a.sample_pct < 100:
    train = train.sample(fraction=a.sample_pct / 100.0, seed=42)
moyenne_globale = train.select(F.avg("rating")).first()[0]

essais = []
meilleur = None
for rank, reg in grille:
    als = ALS(userCol="user_id", itemCol="movie_id", ratingCol="rating",
              rank=rank, regParam=reg, maxIter=10, coldStartStrategy="drop",
              seed=42, nonnegative=True)
    modele = als.fit(train)
    pred_connus = modele.transform(test).select("user_id", "movie_id", "rating", "prediction")
    # repli : film inconnu mais utilisateur connu -> moyenne de l'utilisateur ; sinon moyenne globale
    moyennes_users = train.groupBy("user_id").agg(F.avg("rating").alias("moyenne_user"))
    cold = (test.join(pred_connus.select("user_id", "movie_id"), ["user_id", "movie_id"], "left_anti")
            .join(moyennes_users, "user_id", "left")
            .select("user_id", "movie_id", "rating", "moyenne_user")
            .withColumn("prediction", F.coalesce("moyenne_user", F.lit(moyenne_globale)))
            .select("user_id", "movie_id", "rating", "prediction"))
    pred = pred_connus.unionByName(cold)
    rmse, mae = evaluate(pred)
    essais.append((rank, reg, rmse, mae))
    print(f"rank={rank:2d} reg={reg:<4} -> RMSE = {rmse:.4f} | MAE = {mae:.4f}", flush=True)
    if meilleur is None or rmse < meilleur[2]:
        meilleur = (rank, reg, rmse, mae, modele)

rank, reg, rmse, mae, modele = meilleur
print(f"\nMeilleur reglage : rank={rank}, regParam={reg} (RMSE = {rmse:.4f})")

# predictions du meilleur reglage, avec repli (moyenne utilisateur, sinon globale)
pred_connus = modele.transform(test).select("user_id", "movie_id", "rating", "prediction")
moyennes_users = train.groupBy("user_id").agg(F.avg("rating").alias("moyenne_user"))
cold = (test.join(pred_connus.select("user_id", "movie_id"), ["user_id", "movie_id"], "left_anti")
        .join(moyennes_users, "user_id", "left")
        .select("user_id", "movie_id", "rating", "moyenne_user")
        .withColumn("prediction", F.coalesce("moyenne_user", F.lit(moyenne_globale)))
        .select("user_id", "movie_id", "rating", "prediction"))
pred_complet = pred_connus.unionByName(cold)
pred_complet.write.mode("overwrite").parquet(f"{PRED}/als_tuned")
modele.write().overwrite().save(f"{MODELS}/als/tuned")
spark.createDataFrame([(l,) for l in [f"rank = {rank}", f"regParam = {reg}",
                                      f"rmse = {rmse:.4f}", f"mae = {mae:.4f}"]],
                      ["meta"]).write.mode("overwrite").csv(f"{MODELS}/als/tuned_meta")

lignes = ["# Reglage d'ALS (grille rank x regParam)", "",
          "| rank | regParam | RMSE | MAE |", "|---|---|---|---|"]
lignes += [f"| {r} | {g} | {rm:.4f} | {ma:.4f} |" for r, g, rm, ma in essais]
lignes += ["", f"**Meilleur reglage : rank = {rank}, regParam = {reg}** (RMSE = {rmse:.4f}, MAE = {mae:.4f}).",
           "", "- rank : taille des profils de gout. Plus grand = plus fin mais risque de sur-apprentissage.",
           "- regParam : regularisation. Plus grand = modele plus simple, moins colle aux notes d'entrainement.",
           "- maxIter fixe a 10 pour tous les essais (comparaison equitable)."]
save_doc("tuning_als.md", lignes)
spark.stop()
