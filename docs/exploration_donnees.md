# Exploration de MovieLens 25M (semaine 1, etudiant 4)

Source : GroupLens, https://files.grouplens.org/datasets/movielens/ml-25m.zip
Checksum MD5 verifie : `6b51fb2759a8657d3bfcbfc42b592ada` (taille exacte : 261 978 986 octets).
Licence : usage de recherche, pas de redistribution (les donnees ne sont pas dans le depot ;
le script `scripts/download_data.sh` verifie le checksum avant de dezipper).

## Fichiers utilises

| Fichier | Contenu | Volume |
|---|---|---|
| `ratings.csv` | userId, movieId, rating, timestamp | 25 000 095 notes |
| `movies.csv` | movieId, title, genres | 62 423 films |

## evenement et schema

Un evenement = la note qu'un utilisateur attribue a un film a un instant donne.
- Identifiant : paire (userId, movieId) ; identifiant technique : id auto-incremente dans PostgreSQL
- Horodatage : `timestamp` (epoch en secondes) -> colonne `rating_ts`
- Signal d'interaction : `rating`, echelle 0.5 a 5.0 par pas de 0.5 (10 valeurs possibles)

## Constatations (exploration locale, a reconfirmer sur le cluster en semaine 2)

- **25 000 095 notes**, **162 541 utilisateurs**, **59 047 films notes** (movies.csv en liste 62 423)
- **Periode couverte : 09/01/1995 -> 21/11/2019** (24 ans)
- **Qualite : zero doublon (userId, movieId), zero note hors [0.5, 5.0], zero timestamp nul.**
  Le jeu est propre ; le `dropDuplicates` prevu dans `batch/indicators.py` reste utile quand meme,
  car un rejeu interrompu ou un snapshot Debezium rejoue peut lui-meme creer des doublons.
- **Distribution asymetrique** : 26,6 % de notes a 4.0, 19,6 % a 3.0, seulement 4,7 % sous 2.0.
  Les utilisateurs notent generalement les films qu'ils attendaient d'aimer.
- **Sparsite extreme : 99,74 % de la matrice utilisateur x film est vide.**
  C'est LA justification du choix d'ALS : les modeles factorisation apprennent sur les
  interactions observees et generalisent vers les cases vides, la ou un filtre collaboratif
  naif (similarite sur la matrice dense) echoue a cette echelle.
- **Activite tres inegale par utilisateur** : mediane ~71 notes, minimum 20 (le minimum du jeu),
  maximum 32 202. Justifie un filtrage eventuel des utilisateurs tres actifs (outliers) et
  montre qu'un seuil minimal de notes par film sera necessaire pour des recommandations fiables.

## Date de coupure (proposition, a valider en reunion)

Notes restantes a rejouer selon la date choisie (le reste forme l'historique) :

| Date de coupure | Notes a rejouer | Historique |
|---|---|---|
| 2019-01-01 | 1 200 744 | 23,8 M |
| 2019-04-01 | 817 033 | 24,2 M |
| 2019-07-01 | 494 897 | 24,5 M |
| 2019-09-01 | 288 547 | 24,7 M |

Recommandation : **2019-07-01**. Un demi-million d'evenements rejoues suffit pour une
demonstration de flux visible sans saturer la memoire des machines (cf. mise en garde du plan
sur le snapshot initial Debezium), et l'annee 2019 complete d'historique reste representative.
La meme date servira de decoupage temporel entrainement/test pour ALS (semaine 3) :
entrainer sur les notes < coupure, evaluer sur les notes >= coupure, sans jamais predire le passe
a partir du futur.

## Candidats pour les trois techniques ML (semaine 3, a valider avec l'enseignante)

1. **ALS** (Spark ML, filtrage collaboratif) — technique a regler ensuite : rank, regParam, iterations
2. **Reference simple (baseline)** : note moyenne par film (ou popularite) — exigee par la fiche
3. **Technique n°3** : soit un second filtrage collaboratif (SVD implicite), soit un modele
   par regression sur metadonnees (genre + moyenne du film + moyenne de l'utilisateur).
   Baseline + ALS + une 3e = les trois techniques comparees exigees par la fiche.

Metriques prevues : RMSE + Precision@K / Recall@K (scenario : top-K recommandations par utilisateur).
