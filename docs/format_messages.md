# Format des messages Kafka (fige — à ne plus changer sans accord de l'étudiant 2)

## Topic

`movielens.public.ratings`

Construction : `topic.prefix` (movielens) + schéma (`public`) + table (`ratings`).
Type d'opérations attendues : `c` (insertion). Les `r` (snapshot) n'apparaîtront qu'en semaine 2,
au chargement de l'historique.

## Configuration Debezium retenue

- Connecteur : `io.debezium.connector.postgresql.PostgresConnector`, plugin `pgoutput`
- Enveloppe **avec schéma**, **non aplatie** (avec schema, not flattened) : les champs utiles
  sont sous `payload.after`
- `snapshot.mode=initial` (vide à la création, donc pas de snapshot en semaine 1)
- Valeur JSON par défaut : conversion JSON du format Kafka Connect (cf. capture)

## Exemple de message (raccourci, sans informations sensibles)

```json
{"schema": {"...": "enveloppe complete avec before/after/source/op"},
 "payload": {"before": null,
             "after": {"id": 3, "user_id": 42, "movie_id": 1,
                       "rating": 5.0, "rating_ts": 1735862400},
             "source": {"db": "movielens", "table": "ratings", "...": "..."},
             "op": "c", "ts_ms": 1792959556300}}
```

## Champs retenus pour la note (schéma du job d'archivage, étudiant 2)

| Champ | Type JSON | Signification |
|---|---|---|
| `after.user_id` | int32 | identifiant utilisateur |
| `after.movie_id` | int32 | identifiant film |
| `after.rating` | double | note de 0.5 à 5.0 (colonne PostgreSQL en `DOUBLE PRECISION` — pas de type Decimal encodé en base64) |
| `after.rating_ts` | int64 | horodatage en secondes (epoch) |
| `op` | string | `c` = insertion ; ignorer `u`/`d` en filtrant (ou les traiter explicitement plus tard) |

Piège évité : une colonne `NUMERIC` produit un champ `bytes` encodé en base64 (type Decimal de
Kafka Connect). La colonne est donc en `DOUBLE PRECISION` (voir `ingestion/init_db.sql`).

## Recréer le connecteur si la table `ratings` est recréée

La publication logique PostgreSQL reste liée à l'ancienne table après un DROP/CREATE :
supprimer le connecteur, puis `SELECT pg_drop_replication_slot('ratings_slot');` et
`DROP PUBLICATION IF EXISTS ratings_pub;`, puis réenregistrer `ingestion/connectors/ratings-connector.json`.
