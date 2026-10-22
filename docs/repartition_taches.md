# Repartition des taches (semaines 1 et 2, puis apercu des suivantes)

Roles proposes, a adapter. Tout le monde doit comprendre toute l'architecture (l'enseignante peut interroger n'importe qui).
Convention : chaque tache peut etre creee comme une Issue GitHub, assignee, avec le label de la semaine.

## Jour 0 (tous)

- [ ] Creer le depot, inviter les 4 membres, proteger `main`
- [ ] Verifier Docker/Git chez chacun et noter les ressources (docs/architecture.md)
- [ ] Choisir le langage Spark du groupe
- [ ] Envoyer le sujet a l'enseignante et conserver sa reponse
- [ ] Creer le document du rapport partage (5 rubriques de la fiche)

## Etudiant 1 : Source de donnees

Semaine 1
- [ ] S1-E1-1 Telecharger MovieLens 25M (script `scripts/download_data.sh`), verifier le checksum
- [ ] S1-E1-2 PostgreSQL avec `wal_level=logical`, table `ratings`
- [ ] S1-E1-3 Kafka + Kafka Connect + Debezium (fichier `infra/docker-compose.ingestion.yml`)
- [ ] S1-E1-4 Enregistrer le connecteur (`ingestion/connectors/`), statut RUNNING
- [ ] S1-E1-5 Tester : une insertion dans PostgreSQL apparait dans le topic Kafka
- [ ] S1-E1-6 Script de rejeu `ingestion/replay_ratings.py`
- [ ] S1-E1-7 Documenter le format des messages (`docs/format_messages.md`)

Semaine 2
- [ ] S2-E1-1 Figer le format des messages avec l'etudiant 2
- [ ] S2-E1-2 Charger l'historique (notes avant la date de coupure) et verifier le snapshot Debezium
- [ ] S2-E1-3 Fiabiliser le rejeu (debit reglable, reprise, journal d'execution)
- [ ] S2-E1-4 Preparer le scenario de demonstration avec l'etudiant 3

## Etudiant 2 : Streaming

Semaine 1
- [ ] S1-E2-1 Relever les versions Spark/Scala et choisir le connecteur Kafka de Spark compatible
- [ ] S1-E2-2 Job de test : topic de test -> affichage console
- [ ] S1-E2-3 Etudier l'enveloppe Debezium (before, after, op)
- [ ] S1-E2-4 Aider a executer un job de test sur le cluster Spark
- [ ] S1-E2-5 Squelette `streaming/archive_ratings.py`

Semaine 2
- [ ] S2-E2-1 Finaliser l'archivage Kafka -> HDFS en Parquet, avec checkpoint
- [ ] S2-E2-2 Soumettre sur le cluster (pas en local)
- [ ] S2-E2-3 Verifier la croissance de l'archive pendant le rejeu
- [ ] S2-E2-4 Tester et documenter la reprise apres arret

## Etudiant 3 : Infrastructure et README

Semaine 1
- [ ] S1-E3-1 `infra/docker-compose.yml` : namenode, 2 datanodes (volumes distincts), spark-master, 2 workers ; versions fixees
- [ ] S1-E3-2 HDFS avec replication 2, verification `dfsadmin -report` et `fsck`
- [ ] S1-E3-3 Job Spark de test lisant HDFS, soumis au cluster
- [ ] S1-E3-4 Squelette du README, commandes notees au fur et a mesure
- [ ] S1-E3-5 Tableau des versions et des ressources (`docs/architecture.md`)

Semaine 2
- [ ] S2-E3-1 Arborescence HDFS (`/data/raw/ratings`, `/data/ref/movies`, `/checkpoints/...`)
- [ ] S2-E3-2 Controler replication et taille de l'archive
- [ ] S2-E3-3 Gerer la memoire (limites des workers/jobs)
- [ ] S2-E3-4 README de lancement teste depuis zero

## Etudiant 4 : Batch, ML et rapport

Semaine 1
- [ ] S1-E4-1 Explorer un echantillon de ratings.csv
- [ ] S1-E4-2 Documenter les donnees (provenance, licence, volume, schema, signal)
- [ ] S1-E4-3 Choisir avec l'etudiant 1 la date de coupure historique / flux
- [ ] S1-E4-4 Preparer la semaine 3 (reference, metriques, 3 techniques) et demander l'avis de l'enseignante
- [ ] S1-E4-5 Assembler le document du rapport, tableau des contributions

Semaine 2
- [ ] S2-E4-1 `batch/indicators.py` : Spark SQL sur les Parquet, sur le cluster
- [ ] S2-E4-2 Indicateurs : volumes, sparsite, distribution des notes, films populaires (avec minimum de notes), activite, notes par utilisateur
- [ ] S2-E4-3 Controle qualite (doublons, nulls, hors intervalle)
- [ ] S2-E4-4 Retenir 3 ou 4 resultats cles interpretes pour le rapport

## Apercu des semaines suivantes

- Semaine 3 : preparation, decoupage temporel, reference simple, 3 techniques ML, tuning d'une technique (E4 pilote ; E2 et E3 en soutien : sauvegarde et versionnement du modele, execution sur le cluster ; E1 : jeu de test rejouable)
- Semaine 4 : job d'inference en streaming (E2), base de restitution (E1), tableau de bord (E3 ; E4 : indicateurs a afficher), gestion du cold start (E4 + E2)
- Semaines 5 a 7 : reprise et delai observe (E2, E3), depot reproductible teste depuis zero (E3), rapport (E4 + tous), video (tous)
