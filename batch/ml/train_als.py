# Entraîne le modele ALS (factorisation de matrices) sur les notes d'entrainement.
#   scripts/spark_submit.sh batch/ml/train_als.py --rank 10 --reg 0.1 --iters 10 --version v1
#
# ALS apprend un "profil de gout" par utilisateur et un "profil" par film, de sorte
# que le produit des deux approche la note observee. Les cases vides (non notees)
# deviennent donc predictibles : c'est la reponse a la sparsite de 99,74 %.
#
# coldStartStrategy="drop" : pendant l'evaluation, ALS met NaN pour les utilisateurs
# ou films jamais vus a l'entrainement ; on retire ces lignes, puis on les remplace
# remplacees par un repli (moyenne de l'utilisateur, sinon moyenne globale).
import argparse
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F
from ml_common import TRAIN, TEST, PRED, evaluate, get_spark, save_model

ap = argparse.ArgumentParser()
ap.add_argument("--rank", type=int, default=10, help="taille des profils de gout")
ap.add_argument("--reg", type=float, default=0.1, help="regularisation (plus grand = plus simple)")
ap.add_argument("--iters", type=int, default=10)
ap.add_argument("--version", default="v1")
ap.add_argument("--sample-pct", type=int, default=100)
a = ap.parse_args()

spark = get_spark("train_als")

train = spark.read.parquet(TRAIN)
test = spark.read.parquet(TEST)
if a.sample_pct < 100:
    train = train.sample(fraction=a.sample_pct / 100.0, seed=42)

als = ALS(userCol="user_id", itemCol="movie_id", ratingCol="rating",
          rank=a.rank, regParam=a.reg, maxIter=a.iters,
          coldStartStrategy="drop", seed=42, nonnegative=True)
modele = als.fit(train)

# evaluation. coldStartStrategy="drop" a retiré du transform() les lignes du test
# dont l'utilisateur ou le film était inconnu de l'entraînement ; on les récupère
# et on les prédit avec la moyenne globale (repli), pour que TOUT le jeu de test
# soit prédit : comparaison équitable avec les autres modèles.
moyenne_globale = train.select(F.avg("rating")).first()[0]
pred_connus = modele.transform(test).select("user_id", "movie_id", "rating", "prediction").cache()
n_cold = test.count() - pred_connus.count()
# repli : film inconnu mais utilisateur connu -> moyenne de l'utilisateur ;
# utilisateur aussi inconnu -> moyenne globale.
moyennes_users = train.groupBy("user_id").agg(F.avg("rating").alias("moyenne_user"))
cold = (test.join(pred_connus.select("user_id", "movie_id"), ["user_id", "movie_id"], "left_anti")
        .select("user_id", "movie_id", "rating")
        .join(moyennes_users, "user_id", "left")
        .withColumn("prediction", F.coalesce("moyenne_user", F.lit(moyenne_globale)))
        .select("user_id", "movie_id", "rating", "prediction"))
print(f"ALS rank={a.rank} reg={a.reg} iters={a.iters}")
print(f"Lignes du test en démarrage à froid (repli : moyenne utilisateur) : {n_cold}")

pred_complet = pred_connus.unionByName(cold).cache()
rmse, mae = evaluate(pred_complet)
print(f"RMSE (test complet, repli compris) = {rmse:.4f} | MAE = {mae:.4f}")
rmse_c, mae_c = rmse, mae

pred_complet.write.mode("overwrite").parquet(f"{PRED}/als")
save_model(modele, spark, "als", a.version,
           {"rank": a.rank, "reg": a.reg, "iters": a.iters}, rmse_c, mae_c, train.count())
print(f"Modele sauvegarde : /models/als/{a.version}")
spark.stop()
