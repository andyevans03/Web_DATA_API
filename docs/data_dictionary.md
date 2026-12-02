# Dictionnaire de données — `nyc-taxis`

> Une ligne par champ de la sortie `data/raw/nyc-taxis/`. À livrer à la fin de M1.
> Rappel : c'est ce document (avec le `MANIFEST.json`) qui doit suffire à M2 pour travailler **sans lire le code d'ingestion**.

**Source :** NYC TLC Trip Record Data (yellow taxi) · **Code sujet :** `A` · **Format :** Parquet (snappy) · **Partition :** `year=YYYY/month=M` = **mois du fichier TLC** (pas le mois du pickup, voir `known_issues.md` §2)

Codes et libellés : [TLC Yellow Trips Data Dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf). Zones : `data/reference/taxi_zone_lookup.csv`.

| Champ | Type | Unité | Nullable | Exemple | Description | Particularité / piège source |
|---|---|---|---|---|---|---|
| `pickup_datetime_utc` | timestamp (UTC) | — | oui | `2024-01-11T18:01:36Z` | Début du trajet (compteur enclenché) | Source = heure **locale NY naïve** (`tpep_pickup_datetime`), convertie en UTC. `NaT` si heure ambiguë/inexistante au changement d'heure |
| `dropoff_datetime_utc` | timestamp (UTC) | — | oui | `2024-01-11T19:02:10Z` | Fin du trajet | Idem. Peut être **antérieur** au pickup (erreur source) |
| `duration_min` | float | minutes | non | `60.57` | Durée dérivée = dropoff − pickup (heure locale) | **Dérivée par M1.** Valeurs ≤ 0 et > 24 h présentes |
| `vendor_id` | int | code | non | `2` | Fournisseur du système embarqué : 1 Creative Mobile, 2 Curb, 6 Myle, 7 Helix | Codes 6 et 7 apparus récemment (< 0,01 %) |
| `passenger_count` | int | passagers | oui | `2` | Nombre de passagers | **Saisi par le chauffeur** : 0 fréquent, null sur 9,9 % des lignes |
| `trip_distance` | float | **miles** | non | `12.9` | Distance compteur | 0 = compteur non enclenché ; aberrations jusqu'à 398 609 mi |
| `ratecode_id` | int | code | oui | `1` | Tarif final : 1 standard, 2 JFK, 3 Newark, 4 Nassau/Westchester, 5 négocié, 6 groupe, 99 inconnu | `99` = sentinelle « inconnu » (1,1 %) ; null sur 9,9 % |
| `store_and_fwd_flag` | bool | — | oui | `false` | Trajet stocké à bord puis transmis plus tard (pas de connexion) | Source `Y`/`N` convertie en booléen |
| `pu_location_id` | int | zone TLC | non | `138` | Zone de prise en charge (1–265) | **Pas de GPS.** 264 / 265 = zone inconnue / hors NYC |
| `do_location_id` | int | zone TLC | non | `162` | Zone de dépose (1–265) | Idem |
| `payment_type` | int | code | non | `1` | 0 flex fare / non renseigné, 1 carte, 2 espèces, 3 gratuit, 4 litige, 5 inconnu, 6 annulé | `0` = bloc d'enregistrements incomplets (voir `known_issues.md` §3) |
| `fare_amount` | float | USD | non | `66.7` | Tarif compteur (temps + distance) | Négatif sur 1,8 % (remboursements, litiges) |
| `extra` | float | USD | non | `5.0` | Suppléments divers (heure de pointe, nuit) | Peut être négatif |
| `mta_tax` | float | USD | non | `0.5` | Taxe MTA (0,50 $) | Peut être négatif |
| `tip_amount` | float | USD | non | `16.53` | Pourboire | **Uniquement carte** : pourboires espèces non enregistrés |
| `tolls_amount` | float | USD | non | `6.94` | Péages | Peut être négatif |
| `improvement_surcharge` | float | USD | non | `1.0` | Surcharge d'amélioration (1,00 $ depuis 2023) | Peut être négatif |
| `congestion_surcharge` | float | USD | oui | `2.5` | Surcharge de congestion de l'État de NY (2,50 $, depuis 2019) | null sur le bloc `payment_type = 0` |
| `airport_fee` | float | USD | oui | `1.75` | Frais de prise en charge à LGA / JFK | Colonne source `Airport_fee` ou `airport_fee` selon les mois → harmonisée |
| `cbd_congestion_fee` | float | USD | oui | `null` | **Péage congestion pricing Manhattan** (zone CBD, 0,75 $/trajet) | **N'existe qu'à partir de janv. 2025.** Toujours null en 2024 (colonne absente de la source), à ne pas confondre avec 0. Gardée pour un schéma stable si on ajoute 2025 |
| `total_amount` | float | USD | non | `100.92` | Montant total facturé (hors pourboire espèces) | Négatif sur 1,5 % |
| `trip_type` | int | code | oui | `null` | 1 hélé dans la rue, 2 dispatch | **Green uniquement** : toujours null pour yellow (schéma stable entre types) |
| `ehail_fee` | float | USD | oui | `null` | Frais e-hail | **Green uniquement** : toujours null pour yellow |
| `taxi_type` | string | — | non | `yellow` | Type de service TLC | Ajouté par M1 (lignage) |
| `source_file` | string | — | non | `yellow_tripdata_2024-01.parquet` | Fichier TLC d'origine | Ajouté par M1 (lignage) |
| `pickup_in_file_month` | bool | — | non | `true` | Le pickup (heure locale) tombe-t-il dans le mois du fichier ? | Ajouté par M1. `false` sur 420 lignes (dont 41 aux années aberrantes : 2002, 2008, 2009, 2026) |
| `year` | int | — | non | `2024` | Année du fichier TLC | Colonne de **partition** (dans le chemin, pas dans le fichier). Lue en `category` par pandas : caster en int |
| `month` | int | — | non | `1` | Mois du fichier TLC (1–12, sans zéro) | Idem |

## Notes de volumétrie
- Nombre de lignes ingérées : **41 169 720** sur les 12 mois de 2024 (de 2 964 624 en janvier à 3 833 771 en octobre), soit 100 % des fichiers sources
- Période couverte : pickups du **2024-01-01 00:00** au **2024-12-31 23:59** heure NY, soit `2024-01-01` → `2025-01-01` en UTC (MANIFEST)
- Taille sur disque : **≈ 916 Mo** (90 fichiers Parquet de ≤ 500 000 lignes)
- Volume **cible** (échelle M2) : ~3,5 M trajets/mois en yellow, ~3 Md de trajets depuis 2009 (yellow + green + fhvhv, multi-Go). Ajouter des mois dans `config/sources.yml` suffit.

## Conventions
- Tous les horodatages sont en **UTC**. Pour une analyse « heure de la journée » ou « jour de la semaine », reconvertir en `America/New_York`, puisque la demande suit l'heure locale.
- Valeurs manquantes = `null`. Seule sentinelle source conservée telle quelle : `ratecode_id = 99` (inconnu). Les zones 264/265 sont des codes TLC légitimes (« inconnu »).
- **Aucune ligne n'est filtrée en M1.** Les anomalies sont comptées dans `docs/quality_report.json` et décrites dans `docs/known_issues.md`.
