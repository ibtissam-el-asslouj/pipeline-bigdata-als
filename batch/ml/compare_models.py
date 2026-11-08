# Compare tous les modeles de la semaine 3 : lit les predictions de chacun
# (/data/ml/pred/<nom>) et calcule RMSE + MAE. Rien d'autre n'est necessaire :
# chaque script ML a deja ecrit ses predictions au meme format.
#   scripts/spark_submit.sh batch/ml/compare_models.py
import os
from pyspark.sql import functions as F
from ml_common import PRED, evaluate, get_spark, save_doc

NOMS = ["baseline_global", "baseline_film", "als", "als_tuned", "linear", "gbt"]

spark = get_spark("compare_models")

lignes = ["# Comparaison des modeles (RMSE / MAE sur le meme jeu de test)", "",
          "| Modele | RMSE | MAE |", "|---|---|---|"]
tableau = []
for nom in NOMS:
    chemin = f"{PRED}/{nom}"
    try:
        pred = spark.read.parquet(chemin)
    except Exception:
        print(f"{nom} : pas de predictions (script pas encore lance), passe.")
        continue
    rmse, mae = evaluate(pred)
    tableau.append((nom, rmse, mae))
    lignes.append(f"| {nom} | {rmse:.4f} | {mae:.4f} |")
    print(f"{nom:16s} RMSE = {rmse:.4f} | MAE = {mae:.4f}")

if tableau:
    tableau.sort(key=lambda t: t[1])
    meilleur_nom, meilleur_rmse, _ = tableau[0]
    reference = next((t for t in tableau if t[0] == "baseline_global"), tableau[0])
    gain = (reference[1] - meilleur_rmse) / reference[1] * 100
    lignes += ["", f"**Meilleur modele : {meilleur_nom}** (RMSE = {meilleur_rmse:.4f}).",
               f"Gain par rapport a la reference baseline_global : **{gain:.1f} %** de RMSE en moins.",
               "", "Lecture : plus le RMSE est petit, plus les predictions sont proches des vraies notes."]
    save_doc("resultats_ml.md", lignes)
spark.stop()
