# Étude du jeu de données MovieLens 25M

Source : GroupLens (usage de recherche uniquement, pas de redistribution).

## Volumétrie

| Indicateur | Valeur |
|---|---|
| Nombre de notes | 25,000,095 |
| Utilisateurs distincts | 162,541 |
| Films notés | 59,047 (62,423 dans movies.csv) |
| Période | 09/01/1995 -> 21/11/2019 |
| Échelle | 0.5 à 5.0 |

## Qualité

| Contrôle | Résultat |
|---|---|
| Doublons (utilisateur, film) | 0 |
| Notes hors [0.5, 5.0] | 0 |
| Horodatages nuls | 0 |

## Constats

- Sparsité : 99.74 % (matrice utilisateur x film presque vide) -> justifie ALS.
- Distribution des notes :
  - 0.5 : 393,068 (1.6 %)
  - 1.0 : 776,815 (3.1 %)
  - 1.5 : 399,490 (1.6 %)
  - 2.0 : 1,640,868 (6.6 %)
  - 2.5 : 1,262,797 (5.1 %)
  - 3.0 : 4,896,928 (19.6 %)
  - 3.5 : 3,177,318 (12.7 %)
  - 4.0 : 6,639,798 (26.6 %)
  - 4.5 : 2,200,539 (8.8 %)
  - 5.0 : 3,612,474 (14.4 %)
- Activité par utilisateur : min 20, médiane ≈ 70, max 32,202.
- Le filtre anti-doublons du code semaine 2 reste nécessaire (rejeu relancé, snapshot Debezium rejoué).
- Découpage entraînement/test : par date de coupure sur `timestamp` (jamais le futur pour prédire le passé).
