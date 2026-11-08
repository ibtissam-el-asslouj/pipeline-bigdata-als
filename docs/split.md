# Donnees et decoupage temporel

- Echantillon : 10 % des utilisateurs (deterministe, hash de user_id).
- Date de coupure : **28/06/2016** (quantile 0.8 de rating_ts).
- Entrainement = notes jusqu'a la coupure ; test = notes apres.
- On ne predit jamais le passe avec le futur (pas de fuite d'information).

| | Entrainement | Test |
|---|---|---|
| Notes | 1,981,873 | 498,015 |
| Utilisateurs inconnus de l'entrainement | - | 2,475 / 3,120 |
| Films inconnus de l'entrainement | - | 11,008 / 25,289 |

Les utilisateurs et films inconnus (demarrage a froid) recoivent une prediction de repli (moyenne).
