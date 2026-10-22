# Streaming (Spark Structured Streaming)

Dossier de l'etudiant 2.

- `archive_ratings.py` (semaine 2) : lit Kafka, decode l'enveloppe Debezium, ecrit en Parquet dans HDFS avec checkpoint
- `inference_stream.py` (semaine 4) : charge le modele ALS sauvegarde au demarrage et recommande sur les nouveaux evenements

Tous les jobs sont soumis au cluster :

```bash
spark-submit \
  --master spark://spark-master:7077 \
  --packages <connecteur Kafka de Spark compatible avec votre version> \
  streaming/archive_ratings.py
```
