# Comparaison des modeles (RMSE / MAE sur le meme jeu de test)

| Modele | RMSE | MAE |
|---|---|---|
| baseline_global | 1.0793 | 0.8407 |
| baseline_film | 1.0303 | 0.7859 |
| als | 1.0651 | 0.8290 |
| als_tuned | 1.0663 | 0.8296 |
| linear | 1.0253 | 0.8016 |
| gbt | 1.0321 | 0.8068 |

**Meilleur modele : linear** (RMSE = 1.0253).
Gain par rapport a la reference baseline_global : **5.0 %** de RMSE en moins.

Lecture : plus le RMSE est petit, plus les predictions sont proches des vraies notes.
