-- Table des notes (etudiant 1). Creee au premier demarrage du conteneur postgres.
-- Evenement : un utilisateur note un film a un instant donne.
-- Signal d'interaction : rating. Identifiant : id (auto). Horodatage : rating_ts (epoch secondes).

CREATE TABLE IF NOT EXISTS ratings (
    id         BIGSERIAL PRIMARY KEY,
    user_id    INTEGER      NOT NULL,
    movie_id   INTEGER      NOT NULL,
    rating     DOUBLE PRECISION NOT NULL,
    rating_ts  BIGINT       NOT NULL
);

-- Doit etre explicite pour que Debezium diffuser les UPDATE/DELETE (defaut : DEFAULT)
ALTER TABLE ratings REPLICA IDENTITY FULL;
