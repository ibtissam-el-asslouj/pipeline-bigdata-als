-- Base de restitution (base "serving" dans le PostgreSQL existant). Rejouable sans risque.

-- Prédictions : clé unique = pas de doublon, même après une reprise du job
CREATE TABLE IF NOT EXISTS predictions (
    user_id       INTEGER          NOT NULL,
    movie_id      INTEGER          NOT NULL,
    rating        DOUBLE PRECISION NOT NULL,   -- note réelle (pour mesurer l'erreur)
    rating_ts     BIGINT           NOT NULL,
    prediction    DOUBLE PRECISION NOT NULL,
    model_version TEXT             NOT NULL,
    kafka_ts      TIMESTAMP        NOT NULL,   -- arrivée du message dans Kafka
    predicted_at  TIMESTAMP        NOT NULL,   -- moment de la prédiction (délai = predicted_at - kafka_ts)
    PRIMARY KEY (user_id, movie_id, rating_ts)
);

-- Table d'entrée : Spark y écrit en "append" ; le déclencheur redirige chaque ligne vers predictions
-- avec ON CONFLICT DO NOTHING (écriture idempotente), puis ne garde rien ici.
CREATE TABLE IF NOT EXISTS predictions_in (LIKE predictions);

CREATE OR REPLACE FUNCTION predictions_in_redirect() RETURNS trigger AS $$
BEGIN
    INSERT INTO predictions (user_id, movie_id, rating, rating_ts, prediction, model_version, kafka_ts, predicted_at)
    VALUES (NEW.user_id, NEW.movie_id, NEW.rating, NEW.rating_ts, NEW.prediction, NEW.model_version, NEW.kafka_ts, NEW.predicted_at)
    ON CONFLICT (user_id, movie_id, rating_ts) DO NOTHING;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_predictions_in ON predictions_in;
CREATE TRIGGER trg_predictions_in BEFORE INSERT ON predictions_in
    FOR EACH ROW EXECUTE FUNCTION predictions_in_redirect();

-- Indicateurs batch (copiés depuis HDFS /data/indicators par batch/export_indicators.py)
CREATE TABLE IF NOT EXISTS indicators (
    indicator  TEXT NOT NULL,           -- global, distribution_notes, notes_par_mois, top_films
    label      TEXT NOT NULL,
    value      DOUBLE PRECISION,
    extra      TEXT,
    updated_at TIMESTAMP DEFAULT now()
);
