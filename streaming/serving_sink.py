"""Étudiant 2 - Écriture des prédictions dans PostgreSQL (base "serving").
Interface du contrat : write_predictions(df, batch_id), appelée par foreachBatch.
Spark écrit dans predictions_in ; un déclencheur SQL (voir restitution/init_serving.sql) copie vers
predictions avec ON CONFLICT DO NOTHING : une reprise ne crée donc aucun doublon.
Pilote JDBC : lancer avec --packages org.postgresql:postgresql:42.7.3 (scripts/run_predict.sh)."""
import os

JDBC_URL = os.getenv("SERVING_JDBC_URL", "jdbc:postgresql://postgres:5432/serving")
PROPS = {"user": os.getenv("POSTGRES_USER", "postgres"),
         "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
         "driver": "org.postgresql.Driver"}
COLUMNS = ["user_id", "movie_id", "rating", "rating_ts", "prediction", "model_version", "kafka_ts", "predicted_at"]


def write_predictions(df, batch_id):
    out = df.select(*COLUMNS)
    n = out.count()
    if n:
        out.write.jdbc(JDBC_URL, "predictions_in", mode="append", properties=PROPS)
    print(f"[batch {batch_id}] {n} prédictions envoyées à PostgreSQL", flush=True)
