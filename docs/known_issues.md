# Known Issues – NYC Taxis

## 1. Horodatages et changement d'heure

Les horodatages d'origine sont exprimés en heure locale
de New York, puis convertis en UTC.

Certaines dates ambiguës ou inexistantes lors des
changements d'heure peuvent devenir NaT.

La durée calculée en heure locale peut également
être affectée par ces changements.

## 2. Partitionnement temporel

Les partitions year/month sont basées sur la date
locale de départ et non sur la date UTC.

## 3. Trajets hors du mois attendu

- Nombre de lignes initiales : 15 000
- Nombre de lignes écartées : 39
- Nombre de lignes conservées : 14 961
- Taux de lignes écartées : 0,26 %

Les trajets hors du mois attendu ont été exclus
pendant l'ingestion.
| Mois | Lignes initiales | Lignes conservées | Lignes écartées |
|---|---:|---:|---:|
| Janvier | 5 000 | 4 991 | 9 |
| Février | 5 000 | 4 989 | 11 |
| Mars | 5 000 | 4 981 | 19 |
| **Total** | **15 000** | **14 961** | **39** |


## 4. Limite de géolocalisation

Les lieux de départ et d'arrivée sont identifiés
par PULocationID et DOLocationID.

Les coordonnées GPS exactes ne sont pas disponibles.

## 5. Absence de données en temps réel

La source TLC fournit des fichiers mensuels historiques.
Le streaming devra donc être simulé dans le module M2.

## 6. Représentativité des données

Seules les 5 000 premières lignes de chaque mois
sont sélectionnées avant filtrage.

L'échantillon n'est pas aléatoire et ne représente
pas nécessairement l'ensemble des trajets de NYC.

## 7. Contrôle de la qualité des données

Les contrôles ont été réalisés avec Python et Pandas
sur les 14 961 trajets conservés après ingestion.

| Anomalie | Nombre | Pourcentage |
|---|---:|---:|
| Doublons | 0 | 0 % |
| Distance nulle | 271 | 1,81 % |
| Distance négative | 0 | 0 % |
| Durée nulle | 3 | 0,02 % |
| Durée négative | 0 | 0 % |
| Nombre de passagers égal à 0 | 176 | 1,18 % |
| Tarif négatif | 298 | 1,99 % |
| Pourboire négatif | 1 | 0,01 % |
| Montant total négatif | 300 | 2,01 % |

Aucun doublon, aucune distance négative et aucune
durée négative n'ont été détectés.

Les distances et durées nulles peuvent correspondre
à des trajets annulés ou à des erreurs de saisie.

Les montants négatifs peuvent correspondre à des
remboursements ou à des corrections de transactions.

Ces hypothèses restent à vérifier.

Un même trajet peut présenter plusieurs anomalies.

Aucune valeur manquante n'a été détectée dans les données.

## 8. Valeurs extrêmes

Certaines valeurs atypiques ont été identifiées :

| Variable | Minimum | Maximum |
|---|---:|---:|
| trip_distance (miles) | 0 | 58,08 |
| duration_min (minutes) | 0 | 1 435,13 |
| fare_amount (USD) | -800 | 800 |
| tip_amount (USD) | -2 | 110,85 |
| total_amount (USD) | -801 | 801 |

La durée maximale d'un trajet est proche de 24 heures,
ce qui constitue une valeur atypique à vérifier.

Ces valeurs peuvent influencer les moyennes et les
analyses statistiques.

Aucune modification des données n'a été effectuée
lors de ces contrôles.


### Recommandations pour le module M2

- Vérifier les trajets avec une distance ou une durée nulle.
- Identifier la signification des montants négatifs.
- Contrôler les valeurs extrêmes avant les analyses.
- Tenir compte du fuseau horaire et des limites de l'échantillon.

Les données sont conservées en l'état pour le module M2.
