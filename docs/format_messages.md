# Format des messages Kafka (contrat ingestion -> streaming) — figé

- **Topic** : `movielens.public.ratings` (préfixe `movielens` + schéma `public` + table `ratings`)
- **Enveloppe** : Debezium 2.7.3, JSON avec `schema` + `payload`
- **Champs utilisés** :

| Champ | Type | Sens |
|---|---|---|
| `payload.op` | string | `c` création, `r` snapshot, `u` mise à jour, `d` suppression |
| `payload.after.id` | int | identifiant technique de la ligne PostgreSQL |
| `payload.after.user_id` | int | utilisateur (`userId` MovieLens) |
| `payload.after.movie_id` | int | film (`movieId` MovieLens) |
| `payload.after.rating` | double | note 0.5 à 5.0 (signal d'interaction) |
| `payload.after.rating_ts` | long | horodatage de la note, epoch en secondes |

Exemple :

```json
{"payload": {"before": null,
             "after": {"id": 3, "user_id": 42, "movie_id": 1, "rating": 5.0, "rating_ts": 1735862400},
             "op": "c"}}
```

Règles :
- le streaming ne conserve que `op` ∈ {`c`, `r`} avec `after` non nul ;
- `rating` est en DOUBLE PRECISION (NUMERIC serait encodé en base64 par Debezium) ;
- `user_id = 0` est réservé aux notes de test (filtré dans `batch/indicators.py`).
