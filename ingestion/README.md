# Ingestion (PostgreSQL -> Debezium -> Kafka)

Dossier de l'etudiant 1.

- `replay_ratings.py` : rejoue les notes recentes dans PostgreSQL par lots, avec un debit reglable
- `connectors/ratings-connector.template.json` : modele de configuration du connecteur Debezium (a adapter a votre version, sans mot de passe)
- Format des messages : voir `docs/format_messages.md`

Enregistrement du connecteur (exemple) :

```bash
curl -X POST -H 'Content-Type: application/json' \
     --data @ingestion/connectors/ratings-connector.json \
     http://localhost:8083/connectors
curl http://localhost:8083/connectors/ratings-connector/status
```
