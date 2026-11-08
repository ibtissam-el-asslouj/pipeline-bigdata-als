"""Étudiant 4 - Compare la référence et les trois techniques sur LE MÊME jeu de test.
Lit les prédictions déjà écrites par chaque script dans /data/ml/pred/<nom> ; ignore celles qui manquent.
  scripts/spark_submit.sh batch/ml/compare_models.py"""
from ml_common import DOCS, PRED, get_spark, evaluate

NAMES = ["baseline_global", "baseline_film", "als", "als_tuned", "linear", "gbt"]
LABELS = {"baseline_global": "Référence : moyenne globale", "baseline_film": "Référence : moyenne par film",
          "als": "ALS (réglage par défaut)", "als_tuned": "ALS réglé (tuning)",
          "linear": "Régression linéaire", "gbt": "GBT (arbres)"}

spark = get_spark("compare_models")
rows = []
for n in NAMES:
    try:
        rows.append((n, evaluate(spark.read.parquet(f"{PRED}/{n}"))))
    except Exception:
        print(f"[ignoré] pas de prédictions pour {n}")

ref = dict(rows).get("baseline_film", {}).get("rmse")
md = ["# Comparaison des modèles (même jeu de test)", "",
      "| Modèle | RMSE | MAE | Notes évaluées | Gain RMSE vs moyenne par film |", "|---|---|---|---|---|"]
for n, m in sorted(rows, key=lambda r: r[1]["rmse"]):
    gain = f"{(ref - m['rmse']) / ref * 100:+.1f} %" if ref else "-"
    md.append(f"| {LABELS[n]} | {m['rmse']} | {m['mae']} | {m['n']:,} | {gain} |")
md += ["", "## Interprétation (à rédiger par l'équipe)", "",
       "- Quel modèle est le meilleur, et de combien par rapport à la référence ?",
       "- Que se passe-t-il pour les utilisateurs et films inconnus (démarrage à froid) ?",
       "- Limites : échantillon, découpage temporel, métrique de note et non de classement.", ""]
open(f"{DOCS}/resultats_ml.md", "w", encoding="utf-8").write("\n".join(md))
print("\n".join(md))
spark.stop()
