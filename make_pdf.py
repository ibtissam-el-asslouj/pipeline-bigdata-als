# -*- coding: utf-8 -*-
"""Génère le PDF simplifié « Ce que j'ai fait – Semaines 3-4 » en français.
Les captures sont incluses si elles existent dans docs/captures/, sinon
un cadre 'à insérer' est dessiné.
"""
import os
from fpdf import FPDF

BASE = os.path.dirname(os.path.abspath(__file__))
CAP = os.path.join(BASE, "docs", "captures")
OUT = os.path.join(os.path.dirname(BASE), "Ce_que_jai_fait_S3_S4.pdf")

CAPTURES = {
    "spark_ui.png":     "Écrans 1 – Spark Master : 2 workers ALIVE, applications als_train / als_checks FINISHED",
    "hdfs_ui.png":      "Écrans 2 – HDFS : répertoires /data (archive Parquet), /models (modèle ALS versionné), /data/indicators",
}

pdf = FPDF(format="A4")
pdf.set_auto_page_break(auto=True, margin=16)

TITRE_FONT, TXT = "DejaVu", 11
FDIR = os.path.join(os.environ["WINDIR"], "Fonts")
pdf.add_font("DejaVu", "", os.path.join(FDIR, "segoeui.ttf"))
pdf.add_font("DejaVu", "B", os.path.join(FDIR, "segoeuib.ttf"))

def h1(t):
    pdf.set_font("DejaVu", "B", 16); pdf.cell(0, 10, t, ln=1)
def h2(t):
    pdf.ln(2); pdf.set_font("DejaVu", "B", 13); pdf.set_text_color(20, 90, 160); pdf.cell(0, 8, t, ln=1); pdf.set_text_color(0)
def p(t, b=False):
    pdf.set_x(pdf.l_margin)
    pdf.set_font("DejaVu", "B" if b else "", TXT); pdf.multi_cell(0, 6, t)

# ---------- page 1 ----------
pdf.add_page()
pdf.set_font("DejaVu", "B", 20); pdf.cell(0, 12, "Pipeline Big Data ALS - point Semaines 3-4", ln=1)
pdf.set_font("DejaVu", "", 11); pdf.cell(0, 6, "Aya KHADRAOUI - Novembre 2026", ln=1); pdf.ln(4)
p("Ce document resume ce que j'ai realise en autonomie ces derniers jours : j'ai remis "
  "l'environnement sur pied sur ma machine Windows, j'ai reproduit les jalons des semaines 1 et 2 "
  "de bout en bout, puis j'ai implemente et terminé le jalon ML (semaines 3-4) : entraînement, "
  "reglage et sauvegarde du modele ALS dans HDFS.")

h2("1. Recapitulatif - ce qui a ete fait")
rows = [
    ("Environnement", "9 conteneurs Docker operationnels : HDFS (1 NameNode + 2 DataNodes), Spark (master + 2 workers), PostgreSQL, Kafka, Debezium"),
    ("Semaines 1-2 reproduites", "20 000 notes rejouees : PostgreSQL -> Debezium -> Kafka -> Spark Structured Streaming -> archive Parquet /data/raw/ratings (checkpoint + dedoublonnage)"),
    ("Donnees de reference", "MovieLens 25M telecharge, integrite verifiee (MD5), movies.csv + ratings.csv places dans /data/ref"),
    ("Jalon ML (semaines 3-4)", "batch/als_train.py : lecture Parquet, dedoublonnage, decoupage temporel, baseline popularite vs ALS, sauvegarde + versionnement du modele"),
    ("Resultats", "ALS regle (rank=8, regParam=0.2) : RMSE test 1.032 et MAE test 0.824, contre 1.131 / 0.910 pour la baseline. Grille complete avec RMSE et MAE enregistree"),
    ("Artefacts dans HDFS", "/models/als (dernier modele) + version datee ; /data/indicators/als_metriques, als_grille_rmse, als_exemples_recommandations"),
]
for k, v in rows:
    pdf.set_font("DejaVu", "B", TXT - 1); pdf.cell(45, 6, k)
    pdf.set_font("DejaVu", "", TXT - 1); pdf.multi_cell(0, 6, v)
    pdf.ln(1)

h2("2. Resultats - grille de reglage ALS (RMSE et MAE)")
table = [("config", "", "RMSE tr.", "RMSE te.", "MAE tr.", "MAE te."),
         ("rank 8", "reg 0.05", "0.386", "1.269", "0.262", "0.972"),
         ("rank 8", "reg 0.2", "0.582", "1.032", "0.448", "0.824"),
         ("rank 16", "reg 0.05", "0.264", "1.287", "0.176", "1.017"),
         ("rank 16", "reg 0.2", "0.560", "1.033", "0.433", "0.830")]
for i, r in enumerate(table):
    bold = "B" if i == 0 else ""
    pdf.set_font("DejaVu", bold, TXT - 1)
    for c in r:
        pdf.cell(30, 7, c, border=1)
    pdf.ln()
pdf.ln(2)
p("Baseline popularite (moyenne par film) : RMSE test = 1.131, MAE test = 0.910. La configuration "
  "retenue (rank 8, regParam 0.2) ameliore les deux metriques. Le test ne porte que sur 166 notes "
  "(la derniere note de chaque utilisateur) ; les chiffres seront plus stables sur le dataset complet.")
p("MAE < RMSE : que quelques grosses erreurs (bad predictions) pese plus lourd en RMSE - utile pour "
  "la comparaison avec la regression du collegue 2.")

# ---------- captures + environnement ----------
pdf.add_page()
h2("3. Resultats en graphiques (donnees reelles des runs)")
fig1 = os.path.join(CAP, "als_rmse_grid.png")
pdf.image(fig1, w=pdf.w - 30); pdf.ln(3)
p("Plus le rang augmente, plus le modele colle au train mais moins il generalise ; "
  "la regularisation (regParam=0.2) corrige ce sur-apprentissage. Le modele final est marque.")
fig2 = os.path.join(CAP, "als_chaine.png")
pdf.image(fig2, w=pdf.w - 30); pdf.ln(3)

h2("4. Captures d'ecran (preuves)")
for f, legende in CAPTURES.items():
    path = os.path.join(CAP, f)
    if os.path.exists(path):
        pdf.set_font("DejaVu", "B", TXT); pdf.cell(0, 7, legende, ln=1)
        pdf.image(path, w=pdf.w - 30)
        pdf.ln(3)
    else:
        pdf.set_font("DejaVu", "", TXT - 1); pdf.set_text_color(90)
        pdf.cell(0, 6, f"( {legende} - capture envoyee separement dans la messagerie )", ln=1)
        pdf.set_text_color(0); pdf.ln(2)

h2("5. Points de reproductibilite documentes (Windows)")
notes = [
    "PostgreSQL natif de Windows occupe le port 5432 : override compose qui expose le conteneur sur 5433 (infra/docker-compose.windows.yml).",
    "L'image Spark apache/spark:3.5.1-python3 ne contient pas numpy : 'pip install numpy' dans les 3 conteneurs Spark (utile pour tous les jobs pyspark.ml ; a ajouter au Dockerfile).",
    "WSL2 en 3.7 Go par defaut : les JVM Spark sont tuees par OOM en silence. Fix : .wslconfig avec memory=6GB + 3GB swap.",
    "Decoupage temporel : dedoublonnage par (utilisateur, film), puis rang par utilisateur - evite un jeu d'entrainement vide.",
]
for n in notes:
    p("- " + n)

h2("6. Prochaines etapes")
p("- Semaine 4 : job d'inférence en streaming - charger /models/als, noter en direct les notes arrivant sur Kafka, fallback popularite pour le cold-start.")
p("- Entrainement sur le dataset complet 25M (le script est pret avec --sample pour des iterations rapides).")
p("- Participation au rapport : cette fiche + captures + la grille RMSE.")
p("- Pousse une branche weeks3-4-als sur le depot avec batch/als_train.py, batch/als_checks.py, docs/captures/ et cet PDF.")

pdf.output(OUT)
print("PDF genere :", OUT)
