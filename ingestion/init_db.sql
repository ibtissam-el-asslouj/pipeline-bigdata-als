-- Exécuté automatiquement au 1er démarrage de PostgreSQL.
-- rating en DOUBLE PRECISION (et non NUMERIC) : avec NUMERIC, Debezium encode en base64 (Decimal Kafka Connect).
CREATE TABLE IF NOT EXISTS ratings (
    id        SERIAL PRIMARY KEY,
    user_id   INTEGER          NOT NULL,
    movie_id  INTEGER          NOT NULL,
    rating    DOUBLE PRECISION NOT NULL,
    rating_ts BIGINT           NOT NULL  -- epoch secondes (colonne timestamp de MovieLens)
);
-- Permet à Debezium de diffuser les valeurs avant/après pour UPDATE et DELETE
ALTER TABLE ratings REPLICA IDENTITY FULL;
