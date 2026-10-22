# Pipeline Big Data de bout en bout : recommandation de films (ALS, MovieLens 25M)

Projet du module Big Data (Pr. El Ghali Btihal). Groupe de 4 etudiants. Presentations : semaine du 7 decembre 2026.

Un flux de notes de films (PostgreSQL -> Debezium -> Kafka) est archive dans HDFS, sert a entrainer un modele ALS avec Spark ML,
puis le modele sauvegarde recommande des films sur les nouveaux evenements (Spark Structured Streaming).
Les resultats sont ecrits dans une base de restitution (et, en bonus, affiches dans un tableau de bord).

## Architecture (a completer et a remplacer par un schema dans docs/)

```
Script de rejeu -> PostgreSQL -> Debezium (Kafka Connect) -> Kafka
   -> Spark Structured Streaming -> HDFS (Parquet)           [voie froide]
   -> Spark batch (Spark SQL + ALS) -> modele sauvegarde
   -> Spark Structured Streaming (modele charge) -> base de restitution -> dashboard   [voie chaude]
```

## Equipe

| Etudiant | Nom | Role principal |
|---|---|---|
| 1 | ... | Source de donnees (PostgreSQL, Debezium, Kafka, rejeu) |
| 2 | ... | Streaming (Spark Structured Streaming) |
| 3 | ... | Infrastructure (Docker, HDFS, Spark) et README |
| 4 | ... | Batch, ML et rapport |

Detail des taches : [docs/repartition_taches.md](docs/repartition_taches.md). Journal : [docs/journal.md](docs/journal.md).

## Prerequis et ressources

- Docker et Docker Compose (versions : a completer)
- Git
- RAM allouee a Docker : a completer (recommande : 12 Go ou plus)
- Espace disque : a completer
- Langage des jobs Spark : a completer (ex. Python avec PySpark)

## Demarrage rapide (a completer au fur et a mesure)

1. Cloner le depot, copier `.env.example` vers `.env` et adapter les valeurs.
2. Telecharger les donnees : `bash scripts/download_data.sh` (les donnees ne sont pas dans le depot : licence MovieLens).
3. Demarrer l'infrastructure : `docker compose -f infra/docker-compose.yml up -d` (a completer)
4. Initialisation : creation des dossiers HDFS, enregistrement du connecteur Debezium (voir `ingestion/`).
5. Constitution de l'historique (voir `ingestion/`).
6. Archivage Kafka -> HDFS (voir `streaming/`).
7. Analyses batch (voir `batch/`).
8. Entrainement du modele ALS (voir `batch/`, semaine 3).
9. Inference en streaming (voir `streaming/`, semaine 4).
10. Acces au tableau de bord (voir `dashboard/`, bonus).

## Structure du depot

| Dossier | Contenu |
|---|---|
| `ingestion/` | Script de rejeu, configuration du connecteur Debezium |
| `streaming/` | Jobs Spark Structured Streaming (archivage, inference) |
| `batch/` | Indicateurs Spark SQL, entrainement et evaluation ALS |
| `dashboard/` | Tableau de bord (bonus) |
| `infra/` | docker-compose, Dockerfiles, configurations |
| `scripts/` | Scripts utilitaires (telechargement des donnees...) |
| `docs/` | Journal, repartition des taches, schemas, captures, format des messages |
| `data/` | Donnees locales (ignorees par Git) |

## Donnees et licence

MovieLens 25M, publie par GroupLens. Usage de recherche ; ne pas redistribuer (verifier le README du jeu de donnees). Citer la source dans le rapport.

## Livrables

Code commente, infrastructure reproductible, ce README, rapport (20 pages max), video de 10 minutes.
