# Guide de la semaine 3 – Préparer, entraîner, évaluer et sauvegarder le modèle

**Jalon (fiche du projet) :** modèle évalué, versionné et prêt pour l'inférence.
**Obligatoire :** séparer entraînement et test (transformations apprises sur l'entraînement seulement), donner une référence simple, des métriques adaptées et leur interprétation ; tester **trois techniques ML différentes** et en **régler une**.

## 1. Qui fait quoi

| Étudiant | Bloc | Fichiers qu'il est le seul à modifier |
|---|---|---|
| 1 | Données, découpage, référence simple | `batch/ml/prepare_data.py`, `batch/ml/baseline.py`, `docs/split.md` |
| 2 | ALS et tuning | `batch/ml/train_als.py`, `batch/ml/tune_als.py`, `docs/tuning_als.md` |
| 3 | Variables et régression | `batch/ml/features.py`, `batch/ml/train_regression.py` |
| 4 | Évaluation, comparaison, sauvegarde | `batch/ml/ml_common.py`, `batch/ml/compare_models.py`, `batch/ml/check_model_load.py`, `scripts/run_week3.sh`, `scripts/spark_submit.sh`, `docs/resultats_ml.md`, `docs/GUIDE_SEMAINE3.md`, `README.md` |

Les trois techniques comparées : **ALS**, **régression linéaire**, **GBT** (arbres). La technique réglée : **ALS**.

## 2. Le contrat commun (ne pas le changer sans prévenir les autres)

| Élément | Valeur |
|---|---|
| Entraînement / test | `hdfs://namenode:8020/data/ml/train` et `/data/ml/test` (Parquet) |
| Colonnes | `user_id` (int), `movie_id` (int), `rating` (double), `rating_ts` (long, secondes) |
| Prédictions de chaque modèle | `/data/ml/pred/<nom>` avec `user_id, movie_id, rating, prediction` |
| Noms | `baseline_global`, `baseline_film`, `als`, `als_tuned`, `linear`, `gbt` |
| Modèles sauvegardés | `/models/<technique>/<version>` (+ `_meta` : paramètres et métriques ; `_stats` pour la régression) |
| Métrique commune | `ml_common.evaluate(...)` → RMSE et MAE |
| Graine | `42` partout |
| Découpage | temporel : entraînement = 80 % des notes les plus anciennes, test = les plus récentes |

Chaque script écrit ses prédictions dans `/data/ml/pred/<nom>` : `compare_models.py` n'a donc besoin de rien d'autre pour comparer, et personne n'attend le code des autres.

## 3. Mise en place (tous, une fois)
1. Cloner le dépôt et se mettre à jour : `git checkout main && git pull`.
2. Décompresser le zip de la semaine 3 **dans le dépôt** (les dossiers `batch/ml/`, `docs/`, `scripts/` s'ajoutent).
3. Démarrer le cluster : `scripts/up.sh`, puis vérifier http://localhost:8080 (2 workers).
4. Avoir les données dans HDFS : `scripts/download_data.sh` puis `scripts/init_hdfs.sh`.
5. Créer sa branche : `git checkout -b semaine-3-prenom`.

**Chacun a son propre HDFS.** `/data/ml/train` n'existe donc sur ton PC qu'après avoir lancé `prepare_data.py` toi-même (même résultat pour tous : coupure et échantillon déterministes). Pour tester vite : `--sample-pct 10`.

Ressources : les workers ont 1 Go. Pour ALS et GBT, utilise `EXEC_MEM=900m DRIVER_MEM=700m` devant la commande, et commence avec `--sample-pct 10`.

## 4. Détail par étudiant

### Étudiant 1 – Données, découpage, référence
1. Lancer `scripts/spark_submit.sh batch/ml/prepare_data.py --sample-pct 10`.
2. Lire `docs/split.md` : date de coupure, nombre de notes, **utilisateurs et films inconnus du test** (démarrage à froid).
3. Relancer sans `--sample-pct` pour le jeu complet (plus long).
4. Lancer `scripts/spark_submit.sh batch/ml/baseline.py` : RMSE de la moyenne globale et de la moyenne par film.
5. Expliquer dans le rapport : pourquoi un découpage par date (jamais le futur pour prédire le passé), la date choisie, la suppression des doublons, la référence.
**Terminé quand :** `/data/ml/train`, `/data/ml/test`, `/data/ml/pred/baseline_*` existent, `docs/split.md` est écrit.

### Étudiant 2 – ALS et tuning
1. (Il lui faut `train` et `test` : lancer `prepare_data.py --sample-pct 10` sur son PC.)
2. `scripts/spark_submit.sh batch/ml/train_als.py --rank 10 --reg 0.1 --iters 10 --version v1`.
3. `scripts/spark_submit.sh batch/ml/tune_als.py --small` d'abord, puis la grille complète.
4. Relever le tableau des essais dans `docs/tuning_als.md` et le meilleur réglage.
5. Expliquer : démarrage à froid (utilisateurs et films inconnus → repli sur la moyenne globale) et pourquoi `coldStartStrategy="drop"` pendant la validation.
**Terminé quand :** `/models/als/v1`, `/models/als/tuned`, `/data/ml/pred/als` et `als_tuned` existent.

### Étudiant 3 – Variables et régression
1. (Même besoin de `train` et `test`.)
2. Lire `features.py` : moyennes et nombres de notes de l'utilisateur et du film, année de la note ; calculés sur l'entraînement seulement, avec retrait de la note de la ligne (leave-one-out) pour éviter la fuite d'information.
3. `scripts/spark_submit.sh batch/ml/train_regression.py --model linear`.
4. `EXEC_MEM=900m scripts/spark_submit.sh batch/ml/train_regression.py --model gbt --fit-frac 0.3`.
5. Expliquer : pourquoi ces variables sont disponibles au moment de la prédiction, et pourquoi les statistiques sont sauvegardées avec le modèle (`_stats`, pour l'inférence en semaine 4).
**Terminé quand :** `/models/linear/v1`, `/models/gbt/v1` et les prédictions `linear` et `gbt` existent.

### Étudiant 4 – Évaluation, comparaison, sauvegarde
1. Garder `ml_common.py` stable : c'est le contrat. Toute modification doit être annoncée au groupe.
2. Après que les autres ont produit leurs prédictions : `scripts/spark_submit.sh batch/ml/compare_models.py` → `docs/resultats_ml.md` (tableau trié par RMSE, gain par rapport à la référence).
3. `scripts/spark_submit.sh batch/ml/check_model_load.py --als-version tuned` : recharge chaque modèle et prédit un cas connu, un utilisateur inconnu et un film inconnu.
4. Rédiger l'interprétation (section « à rédiger » de `resultats_ml.md`), les limites, et mettre à jour le `README.md`.
**Terminé quand :** le tableau comparatif existe, les modèles se rechargent, l'interprétation est écrite.

## 5. Git : qui pousse quand ?
**Aucun ordre n'est obligatoire**, à condition que chacun n'ajoute **que ses propres fichiers**.
Chacun garde les fichiers des autres en local (pour exécuter) sans les ajouter à Git :

```bash
# Étudiant 1
git add batch/ml/prepare_data.py batch/ml/baseline.py docs/split.md
# Étudiant 2
git add batch/ml/train_als.py batch/ml/tune_als.py docs/tuning_als.md
# Étudiant 3
git add batch/ml/features.py batch/ml/train_regression.py
# Étudiant 4
git add batch/ml/ml_common.py batch/ml/compare_models.py batch/ml/check_model_load.py \
        scripts/run_week3.sh scripts/spark_submit.sh docs/resultats_ml.md docs/GUIDE_SEMAINE3.md README.md
```
Puis pour tous :
```bash
git status                       # vérifier : seulement VOS fichiers, ni data/, ni .env
git commit -m "Semaine 3 : <votre bloc>"
git pull --rebase origin main
git push -u origin semaine-3-prenom
```
Ouvrir ensuite une Pull Request. Les fusions peuvent se faire dans n'importe quel ordre.
Après chaque fusion : `git checkout main && git pull`, puis les autres reprennent la version de Git des fichiers qu'ils n'ont pas écrits.

## 6. Intégration en fin de semaine
1. Chacun a poussé et fusionné ; tout le monde fait `git pull`.
2. Une personne lance `SAMPLE=10 scripts/run_week3.sh` pour vérifier que tout s'enchaîne sur un petit échantillon, puis la version complète.
3. Compléter `docs/resultats_ml.md` et rédiger la section du rapport « Analyse batch et ML » : indicateurs, préparation, découpage, modèles, métriques, interprétation, version sauvegardée.
4. Garder des captures : `docs/split.md`, le tableau de `tune_als.md`, le tableau de `resultats_ml.md`, `/models` dans HDFS.

## 7. Dépannage
| Problème | Solution |
|---|---|
| `Path does not exist: .../data/ml/train` | Lancer d'abord `prepare_data.py` sur ton PC |
| Conteneur tué ou `OutOfMemory` | `--sample-pct 10`, `EXEC_MEM=900m DRIVER_MEM=700m`, ou fermer les autres conteneurs |
| ALS ou GBT très lent | Échantillon plus petit, `--fit-frac 0.1` pour GBT, `tune_als.py --small` |
| RMSE `NaN` pendant le tuning | Normal sans `coldStartStrategy="drop"` ; déjà géré dans `tune_als.py` |
| Conflit Git | Vous avez modifié le fichier d'un autre : gardez sa version (`git checkout --theirs <fichier>`) |

## 8. Ce que la semaine 4 utilisera
Le modèle choisi (ALS ou régression) sera chargé au démarrage du job de streaming. Pour la régression, les statistiques sauvegardées dans `_stats` permettent de recalculer les variables sur les nouveaux événements. Le choix du modèle final se fait à partir de `docs/resultats_ml.md`.
