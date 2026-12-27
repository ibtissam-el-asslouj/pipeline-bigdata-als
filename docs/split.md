# Données et découpage temporel

- Échantillon : 10 % des utilisateurs (déterministe, hash de user_id).
- Date de coupure : **03/07/2016** (quantile 0.8 de rating_ts, valeur 1467557965).
- Entraînement = notes jusqu'à la coupure ; test = notes après. On ne prédit jamais le passé avec le futur.

| | Entraînement | Test |
|---|---|---|
| Notes | 1,971,944 | 492,384 |
| Utilisateurs inconnus de l'entraînement | - | 2,456 / 3,098 |
| Films inconnus de l'entraînement | - | 10,856 / 24,858 |

Les utilisateurs et films inconnus (démarrage à froid) reçoivent une prédiction de repli (moyenne).
