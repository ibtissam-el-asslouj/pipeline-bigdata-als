# Regles de travail avec Git

- Branche `main` : toujours fonctionnelle. On ne pousse pas directement dessus.
- Une branche par tache, nommee `etudiantN/sujet` (ex. `etudiant3/hdfs-replication`).
- Commits courts et clairs, au present, en francais ou en anglais (un seul choix pour le groupe).
  Exemples : `Ajoute le connecteur Debezium`, `Corrige le schema du job d'archivage`.
- Pull request vers `main`, relue par au moins un autre membre avant la fusion.
- Jamais de secrets, de donnees MovieLens, de fichiers Parquet ni de gros fichiers dans le depot.
- Tout nouveau service ou version : mettre a jour `docs/architecture.md` et `.env.example`.
- Chaque semaine : un point d'integration a quatre, journal mis a jour.
