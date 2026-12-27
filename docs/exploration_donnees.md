# Étude du jeu de données MovieLens 25M

Source : GroupLens (usage de recherche uniquement, pas de redistribution).

## Volumétrie

| Indicateur | Valeur |
|---|---|
| Nombre de notes | 24,860,304 |
| Utilisateurs distincts | 161,632 |
| Films notés | 59,001 (62,423 dans movies.csv) |
| Période | 01/01/1970 -> 21/11/2019 |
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
  - 0.5 : 391,302 (1.6 %)
  - 1.0 : 772,823 (3.1 %)
  - 1.5 : 396,809 (1.6 %)
  - 2.0 : 1,631,734 (6.6 %)
  - 2.5 : 1,255,119 (5.0 %)
  - 3.0 : 4,869,281 (19.6 %)
  - 3.5 : 3,159,633 (12.7 %)
  - 4.0 : 6,603,460 (26.6 %)
  - 4.5 : 2,188,442 (8.8 %)
  - 5.0 : 3,591,701 (14.4 %)
- Activité par utilisateur : min 20, médiane ≈ 70, max 32,202.
- Le filtre anti-doublons du code semaine 2 reste nécessaire (rejeu relancé, snapshot Debezium rejoué).
- Découpage entraînement/test : par date de coupure sur `timestamp` (jamais le futur pour prédire le passé).
