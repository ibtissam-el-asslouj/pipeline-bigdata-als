"""Étudiant 3 - Tableau de bord Streamlit : prédictions en direct (actualisation 5 s) + indicateurs batch."""
import os
import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="Pipeline MovieLens", layout="wide")
CONN = dict(host=os.getenv("PGHOST", "postgres"), port=int(os.getenv("PGPORT", "5432")),
            user=os.getenv("POSTGRES_USER", "postgres"), password=os.getenv("POSTGRES_PASSWORD", "postgres"),
            dbname=os.getenv("SERVING_DB", "serving"))


def q(sql):
    with psycopg2.connect(**CONN) as c, c.cursor() as cur:
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


st.title("Pipeline Big Data – recommandation de films (ALS / MovieLens)")
st.caption("Kafka → Spark Structured Streaming → prédiction → PostgreSQL → ce tableau de bord")


@st.fragment(run_every="5s")
def live():
    try:
        k = q("""SELECT COUNT(*) AS n, AVG(ABS(prediction - rating)) AS mae,
                        AVG(EXTRACT(EPOCH FROM (predicted_at - kafka_ts))) AS delay, MAX(predicted_at) AS last
                 FROM predictions""").iloc[0]
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Notes prédites", f"{int(k['n']):,}")
        c2.metric("Erreur absolue moyenne", "-" if pd.isna(k["mae"]) else f"{k['mae']:.3f}")
        c3.metric("Délai moyen (s)", "-" if pd.isna(k["delay"]) else f"{k['delay']:.1f}")
        c4.metric("Dernière prédiction", "-" if pd.isna(k["last"]) else str(k["last"])[11:19])

        left, right = st.columns(2)
        per_min = q("""SELECT date_trunc('minute', predicted_at) AS minute, COUNT(*) AS predictions
                       FROM predictions GROUP BY 1 ORDER BY 1 DESC LIMIT 30""")
        left.subheader("Prédictions par minute")
        if len(per_min):
            left.bar_chart(per_min.sort_values("minute").set_index("minute"))
        err = q("""SELECT ROUND(ABS(prediction - rating) * 2) / 2 AS erreur, COUNT(*) AS nb
                   FROM predictions GROUP BY 1 ORDER BY 1""")
        right.subheader("Répartition de l'erreur |prédiction − note|")
        if len(err):
            right.bar_chart(err.set_index("erreur"))

        st.subheader("Dernières prédictions")
        st.dataframe(q("""SELECT user_id, movie_id, rating AS note_reelle, ROUND(prediction::numeric, 2) AS prediction,
                                 model_version, predicted_at
                          FROM predictions ORDER BY predicted_at DESC, user_id LIMIT 15"""), use_container_width=True)
    except Exception as e:                       # base vide ou pas encore démarrée
        st.info(f"En attente de données… ({str(e)[:120]})")


live()

st.divider()
st.header("Indicateurs batch (historique HDFS)")
try:
    ind = q("SELECT indicator, label, value, extra FROM indicators")
    if ind.empty:
        st.info("Table indicators vide : lancer scripts/run_export_indicators.sh")
    else:
        gl = ind[ind.indicator == "global"].set_index("label")["value"]
        cols = st.columns(len(gl))
        for col, (name, val) in zip(cols, gl.items()):
            col.metric(name, f"{val:,.3f}" if name == "note_moyenne" else f"{int(val):,}")
        a, b = st.columns(2)
        a.subheader("Distribution des notes")
        a.bar_chart(ind[ind.indicator == "distribution_notes"].set_index("label")["value"])
        b.subheader("Films les mieux notés")
        b.dataframe(ind[ind.indicator == "top_films"].rename(columns={"label": "film", "value": "note moyenne",
                                                                          "extra": "nb notes"})[["film", "note moyenne", "nb notes"]],
                    use_container_width=True)
except Exception as e:
    st.info(f"Indicateurs indisponibles ({str(e)[:120]})")
