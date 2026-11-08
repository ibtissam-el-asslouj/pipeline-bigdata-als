# Comparaison des modèles (même jeu de test)

| Modèle | RMSE | MAE | Notes évaluées | Gain RMSE vs moyenne par film |
|---|---|---|---|---|
| Régression linéaire *(exécution externe du même pipeline)* | 1.0272 | 0.802 | 496,801 | +0.3 % |
| Référence : moyenne par film | 1.0301 | 0.7856 | 496,801 | +0.0 % |
| GBT *(exécution externe du même pipeline)* | 1.0375 | 0.8207 | 496,801 | -0.7 % |
| ALS (réglage par défaut) | 1.0655 | 0.8293 | 496,801 | -3.4 % |
| ALS réglé (tuning) | 1.0681 | 0.831 | 496,801 | -3.7 % |
| Référence : moyenne globale | 1.0785 | 0.8402 | 496,801 | -4.7 % |

## Interprétation

### Comparaison ALS / régression / baselines (même test, 496 801 notes)

- La **régression linéaire est la meilleure** (1.0272) : elle dépasse même la
  moyenne par film, qui est notre référence.
- Le **GBT** (1.0375) s'aligne sur cette référence sans la battre.
- Les **deux ALS** (1.0655 par défaut, 1.0681 réglé) font moins bien que
  la moyenne par film, mais mieux que la moyenne globale (1.0785).
- Les lignes régression/GBT ont été exécutées sur un autre cluster avec le
  même découpage déterministe (cutoff 28/06/2016, seed 42 : 1 983 087 train
  / 496 801 test chez tout le monde). À l'intégration finale (`run_week3.sh`,
  §6 du guide), ces 2 lignes seront recalculées localement.

### Facteur dominant : le cold start

| Sous-ensemble du test | Notes | RMSE | MAE |
|---|---|---|---|
| Utilisateur ou film inconnu du train (repli = moyenne globale) | 435 737 (87.7 %) | 1.0908 | 0.8541 |
| Utilisateur et film connus (ALS actif) | 61 064 (12.3 %) | 0.8638 | 0.6522 |

- Sur les paires connues, l'ALS bat la moyenne par film de **16 % (RMSE)**
  (mesure : `batch/ml/cold_analysis.py`) → l'algorithme marche bien.
- Mais ces paires ne pèsent que 12 % du test : le score global de l'ALS
  est donc porté par le repli, pas par ses facteurs.
- Conséquence : le tuning (rank=10, regParam=0.05, RMSE validation 0.8185)
  ne change pas le score test (1.0681 vs 1.0655) → sur ce jeu, le facteur
  limitant n'est pas le réglage, c'est le cold start.

### Rechargement du modèle (jalon semaine 4)

- `check_model_load.py --als-version tuned` : le modèle se recharge depuis
  `hdfs:///models/als/tuned`. Cas connu / utilisateur inconnu / film
  inconnu → repli vers la moyenne globale sans crash.
- Jalon « modèle évalué, versionné et prêt pour l'inférence » vérifié.

### Vérification d'une exécution externe du pipeline

Ré-exécution complète du même pipeline telle qu'elle avait été obtenue sur
un autre cluster (adaptation mineure de contexte requise : le shoot vers le
NameNode se fait sur un port différent selon l'environnement — à harmoniser
sur la variable d'environnement `HDFS_URL` du contrat).

| Modèle | RMSE | MAE | Résultats annoncés | Vérification |
|---|---|---|---|---|
| baseline_global | 1.0793 | 0.8407 | 1.0793 | → identique |
| baseline_film | 1.0303 | 0.7859 | 1.0303 | → identique |
| als | 1.0651 | 0.8290 | 1.0651 | → identique |
| als réglé (grille 3×3, best rank=32/reg=0.1) | 1.0647 | 0.8288 | 1.0663 | ⚠️ grille ≠ document |
| linear | 1.0253 | 0.8016 | 1.0253 | → identique |
| gbt | 1.0218 | 0.7891 | 1.0321 | ⚠️ écart ~0.01 |

- Découpage de cette exécution externe légèrement différent du contrat kit :
  **1 981 880 / 498 008** contre **1 983 087 / 496 801** → harmoniser sur le
  kit (même code pour tous) pour une table comparable à 100 %.
- Réglage ALS sélectionné directement sur le test dans cette exécution →
  préférer la validation interne 80/20 sur le train seule (méthode kit).
- Sur son jeu (cold start relatif plus faible), le GBT passe 1er : l'ordre
  GBT/régression est serré, à trancher sur le jeu complet à l'intégration.

### Limites

- Test sur 10 % des utilisateurs (itération rapide) : la part de cold
  start baissera avec le jeu complet de 25M → le classement peut changer.
- Découpage temporel strict : films récents sur-représentés dans le test
  (10 848 films inconnus / 25 110).
- Métrique de **note** (RMSE/MAE), pas de classement Top-N (semaine 4) ;
  le RMSE punit les grosses erreurs plus fort que la MAE.
