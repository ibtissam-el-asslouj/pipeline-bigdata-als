# Données et découpage temporel

- Échantillon : 100 % des utilisateurs (déterministe, hash de user_id).
- Date de coupure : **23/06/2016** (quantile 0.8 de rating_ts, valeur 1466688025).
- Entraînement = notes jusqu'à la coupure ; test = notes après. On ne prédit jamais le passé avec le futur.

| | Entraînement | Test |
|---|---|---|
| Notes | 19,992,060 | 5,008,035 |
| Utilisateurs inconnus de l'entraînement | - | 24,694 / 31,097 |
| Films inconnus de l'entraînement | - | 24,602 / 55,203 |

Les utilisateurs et films inconnus (démarrage à froid) reçoivent une prédiction de repli (moyenne).
