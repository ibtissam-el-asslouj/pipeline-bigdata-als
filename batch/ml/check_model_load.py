# Verifie que les modeles sauvegardes se rechargent et prediennent correctement :
#   - un cas connu (utilisateur et film deja vus a l'entrainement) -> prediction cohérente
#   - un utilisateur inconnu et un film inconnu -> repli sur la moyenne, pas de plantage
#   scripts/spark_submit.sh batch/ml/check_model_load.py --als-version tuned
import argparse
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import functions as F, types as T
from ml_common import HDFS, TRAIN, TEST, MODELS, get_spark

ap = argparse.ArgumentParser()
ap.add_argument("--als-version", default="tuned", choices=["v1", "tuned"])
a = ap.parse_args()

spark = get_spark("check_model_load")
train = spark.read.parquet(TRAIN)
test = spark.read.parquet(TEST)
moyenne_globale = train.select(F.avg("rating")).first()[0]

als = ALSModel.load(f"{MODELS}/als/{a.als_version}")
print(f"Modele ALS recharge : /models/als/{a.als_version}")

# 1) un cas connu : la premiere ligne du test dont l'utilisateur et le film sont dans l'entrainement
users_connus = train.select("user_id").distinct()
films_connus = train.select("movie_id").distinct()
cas = (test.join(users_connus, "user_id").join(films_connus, "movie_id").limit(1)
       .select("user_id", "movie_id", "rating"))
p = als.transform(cas).first()
print(f"Cas connu     : user {p['user_id']}, film {p['movie_id']} -> predit {p['prediction']:.2f} (vraie note {p['rating']:.1f})")

# 2) un utilisateur inconnu (id 999999) et un film inconnu (id 999999)
# coldStartStrategy="drop" est sauvegarde dans le modele : transform() retire la ligne.
# On le passe a "nan" pour VOIR la prediction NaN, puis on applique le repli.
schema = T.StructType([T.StructField("user_id", T.IntegerType()),
                       T.StructField("movie_id", T.IntegerType()),
                       T.StructField("rating", T.DoubleType())])
inconnu_user = spark.createDataFrame([(999999, 1, None)], schema)
inconnu_film = spark.createDataFrame([(1, 999999, None)], schema)
als.setColdStartStrategy("nan")
pu = als.transform(inconnu_user).first()["prediction"]
pf = als.transform(inconnu_film).first()["prediction"]
print(f"Utilisateur inconnu -> prediction ALS = {pu} (NaN attendu) -> repli : {moyenne_globale:.2f}")
print(f"Film inconnu        -> prediction ALS = {pf} (NaN attendu) -> repli : {moyenne_globale:.2f}")

# 3) les modeles de regression aussi
from pyspark.ml.regression import LinearRegressionModel, GBTRegressionModel
for m, classe in [("linear", LinearRegressionModel), ("gbt", GBTRegressionModel)]:
    try:
        modele = classe.load(f"{MODELS}/{m}/v1")
        cas_reg = (test.join(train.select("user_id").distinct(), "user_id")
                   .limit(1).select("user_id", "movie_id", "rating", "rating_ts"))
        from features import calculer_stats_train, construire_features, VARIABLES
        su, sf = calculer_stats_train(train)
        f_line = construire_features(cas_reg, su, sf, entrainement=False)
        from pyspark.ml.feature import VectorAssembler
        vars_ = VARIABLES
        p = modele.transform(VectorAssembler(inputCols=vars_, outputCol="features").transform(f_line)).first()
        print(f"Modele {m} recharge : OK (pred {p['prediction']:.2f} pour vraie note {p['rating']:.1f})")
    except Exception as e:
        print(f"Modele {m} : absent ou non recharge ({type(e).__name__})")

spark.stop()
