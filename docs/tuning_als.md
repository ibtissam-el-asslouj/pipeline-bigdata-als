# Tuning d'ALS

Validation interne 80/20 sur l'entraînement, maxIter = 10.

| rank | regParam | RMSE validation |
|---|---|---|
| 10 | 0.05 | 0.8181 |
| 5 | 0.05 | 0.8292 |
| 5 | 0.3 | 0.9136 |
| 10 | 0.3 | 0.9138 |

Meilleur réglage : rank = 10, regParam = 0.05 -> RMSE test = 1.0666.
