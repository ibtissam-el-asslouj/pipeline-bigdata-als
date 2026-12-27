# Comparaison des modèles (même jeu de test)

Jeu de test : 492 384 notes (10 % des utilisateurs, découpage temporel au 03/07/2016, quantile 0,8).
R² calculé par `batch/ml/compute_r2.py` : `1 - SSE/SST` avec `SST = Σ(y − moyenne_test)²`, moyenne du test = 3,5655, SST = 569 091,30.

| Modèle | RMSE | MAE | R² | Notes évaluées | Gain RMSE vs moyenne par film |
|---|---|---|---|---|---|
| Régression linéaire | 1.0262 | 0.8015 | **0.0888** | 492,384 | +0.2 % |
| Référence : moyenne par film | 1.0285 | 0.7842 | 0.0848 | 492,384 | +0.0 % |
| GBT (arbres) | 1.0304 | 0.8066 | 0.0815 | 492,384 | -0.2 % |
| ALS (réglage par défaut) | 1.0639 | 0.828 | 0.0207 | 492,384 | -3.4 % |
| ALS réglé (tuning) | 1.0666 | 0.8298 | 0.0158 | 492,384 | -3.7 % |
| Référence : moyenne globale | 1.0758 | 0.8381 | -0.0013 | 492,384 | -4.6 % |

## Interprétation

- **Meilleur modèle :** la régression linéaire, avec RMSE 1,0262, MAE 0,8015 et R² 0,0888, soit un gain de 0,2 % en RMSE et +0,0040 en R² par rapport à la référence « moyenne par film » (R² 0,0848). Le gain est faible mais réel et obtenu sur le même test.
- **Lecture du R² :** il mesure la part de la variance des notes expliquée par le modèle par rapport à la prédiction triviale « moyenne du test ». Un R² proche de 0,09 signifie qu'on explique ~9 % de la variance : c'est faible, ce qui est normal pour de la recommandation par notes (le goût individuel est très bruité). La moyenne globale a un R² légèrement négatif (-0,0013) car la moyenne du train diffère de celle du test.
- **Démarrage à froid :** le découpage temporel laisse 2 456 utilisateurs et 10 856 films inconnus de l'entraînement dans le test. ALS ne peut pas calculer de facteurs latents pour eux : les prédictions NaN sont remplacées par la moyenne globale (`fill_missing`), ce qui dégrade ses scores (R² ~0,02). Les modèles à features (régression linéaire, GBT) s'appuient sur les moyennes film/utilisateur calculées sur le train et résistent mieux au cold start.
- **Pourquoi ALS est quand même conservé :** sur un jeu complet ou avec moins de cold start, la factorisation matricielle capture des préférences latentes fines que les agrégats ne voient pas. Il a été entraîné, réglé (`rank=10`, `regParam=0.05`, meilleur RMSE de validation 0,8181), sauvegardé et vérifié au rechargement (`check_model_load.py`).
- **Choix pour la semaine 4 :** `linear-v1`, meilleur RMSE/R² sur ce test et plus simple à charger et exécuter en streaming.

## Limites

- Expérience menée sur 10 % des utilisateurs (1 971 944 notes en train / 492 384 en test) pour tenir dans les ressources locales ; le pipeline est identique à 100 % mais les chiffres peuvent évoluer.
- Évaluation par RMSE/MAE/R² sur la **valeur de la note**, pas par métrique de classement (Recall@K, NDCG) ; or l'objectif produit est souvent de bien classer les films.
- Une seule base PostgreSQL locale et un seul modèle servi à la fois.
