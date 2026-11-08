# Reglage d'ALS (grille rank x regParam)

| rank | regParam | RMSE | MAE |
|---|---|---|---|
| 8 | 0.05 | 1.0668 | 0.8301 |
| 8 | 0.3 | 1.0699 | 0.8350 |
| 16 | 0.05 | 1.0663 | 0.8296 |
| 16 | 0.3 | 1.0699 | 0.8350 |

**Meilleur reglage : rank = 16, regParam = 0.05** (RMSE = 1.0663, MAE = 0.8296).

- rank : taille des profils de gout. Plus grand = plus fin mais risque de sur-apprentissage.
- regParam : regularisation. Plus grand = modele plus simple, moins colle aux notes d'entrainement.
- maxIter fixe a 10 pour tous les essais (comparaison equitable).
