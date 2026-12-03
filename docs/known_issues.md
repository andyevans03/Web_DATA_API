# Known issues — NYC Taxi (TLC Yellow, 2025)

> **Rôle de ce document (Contrat M1 → M2, §5)** : lister les pièges détectés à l'ingestion
> pour que M2 ne les redécouvre pas. Chaque anomalie a un titre de niveau 2 (`## KI-xx`) :
> le pipeline les compte automatiquement dans le champ `known_issues_count` de `MANIFEST.json`.
>
> **Lot concerné** : `data/raw/nyc-taxis/year=2025/month=1..12/part-00000.parquet`
> — taxis *yellow*, fichiers mensuels TLC complets (`limit: null`), voir `MANIFEST.json`.
>
> Les volumes chiffrés (« À mesurer ») se calculent avec le script de l'annexe en fin de document.

---

## KI-01 — Horodatages source en heure locale de New York (sans fuseau)

- **Constat** : dans les fichiers TLC, `tpep_pickup_datetime` / `tpep_dropoff_datetime` sont en heure locale de New York, sans information de fuseau (« wall clock »).
- **Traitement M1** : localisation en `America/New_York` puis conversion en UTC → colonnes `pickup_datetime_utc` et `dropoff_datetime_utc` (type timestamp UTC, conforme au §2).
- **Impact M2** : toute analyse « par heure de la journée » ou « par jour » doit reconvertir en heure de New York, sinon les pics sont décalés de 4 à 5 h.

## KI-02 — Valeurs NaT autour des changements d'heure (DST)

- **Constat** : au passage à l'heure d'été (9 mars 2025, 2 h → 3 h) les heures 2:00–2:59 n'existent pas ; au retour à l'heure d'hiver (2 novembre 2025) l'heure 1:00–1:59 existe deux fois.
- **Traitement M1** : ces horodatages impossibles ou ambigus sont mis à `NaT` (valeur manquante) dans les colonnes UTC. Les lignes sont **conservées**.
- **Impact M2** : quelques lignes ont `pickup_datetime_utc` et/ou `dropoff_datetime_utc` nuls en mars et novembre. `duration_min` reste calculée (sur l'heure locale) pour ces lignes.
- **Volume** : à mesurer (annexe).

## KI-03 — Partitions `year`/`month` basées sur l'heure LOCALE

- **Constat** : la partition est dérivée de l'heure locale de prise en charge, pour coller au découpage mensuel des fichiers TLC.
- **Impact M2** : un trajet du 31 janvier à 22 h (NY) est dans `month=1`, alors que son `pickup_datetime_utc` est le 1er février. Filtrer par partition ≠ filtrer par date UTC aux bornes de mois.

## KI-04 — Trajets datés hors du mois du fichier (écartés)

- **Constat** : chaque fichier mensuel TLC contient quelques trajets datés d'un autre mois, voire d'autres années (erreurs de compteur ou de saisie).
- **Traitement M1** : ces lignes sont **écartées** pour ne pas créer de partitions parasites. Leur nombre total est indiqué dans le champ `notes` de `MANIFEST.json`.
- **Impact M2** : `record_count` du MANIFEST est inférieur de ce nombre au total des fichiers sources TLC.

## KI-05 — Durées négatives, nulles ou aberrantes

- **Constat** : `duration_min` peut être ≤ 0 (dépose avant ou en même temps que la prise en charge) ou anormalement longue (plusieurs heures, voire plus d'un jour).
- **Traitement M1** : aucune correction — données brutes conservées.
- **Recommandation M2** : filtrer, par exemple `0 < duration_min ≤ 180`, et documenter le seuil retenu.
- **Volume** : à mesurer (annexe).

## KI-06 — Distances nulles ou extrêmes

- **Constat** : `trip_distance` (en miles) vaut parfois 0 (course annulée, compteur non démarré) ou des valeurs irréalistes (centaines ou milliers de miles).
- **Traitement M1** : aucune correction.
- **Recommandation M2** : filtrer les distances nulles et les valeurs extrêmes ; croiser avec `duration_min` (vitesse moyenne irréaliste).
- **Volume** : à mesurer (annexe).

## KI-07 — Montants négatifs ou nuls

- **Constat** : `fare_amount` et `total_amount` peuvent être négatifs (remboursements, annulations, litiges) ou nuls.
- **Traitement M1** : aucune correction.
- **Recommandation M2** : exclure ou traiter séparément les montants ≤ 0 dans les analyses de chiffre d'affaires et de prix.
- **Volume** : à mesurer (annexe).

## KI-08 — `passenger_count` manquant ou égal à 0

- **Constat** : `passenger_count` est vide pour une partie des trajets et parfois égal à 0 (saisie conducteur non obligatoire).
- **Traitement M1** : valeurs conservées, type entier nullable (`Int64`).
- **Recommandation M2** : ne pas interpréter 0 comme « course à vide » ; traiter les nulls explicitement.
- **Volume** : à mesurer (annexe).

## KI-09 — Pourboires incomplets (`tip_amount`)

- **Constat** : la TLC n'enregistre automatiquement que les pourboires payés **par carte**. Les pourboires en espèces sont absents (souvent 0).
- **Impact M2** : `tip_amount` sous-estime les pourboires réels ; toute analyse des pourboires doit se limiter aux paiements par carte. ⚠ La colonne `payment_type` n'est pas conservée par le pipeline M1 (voir KI-11).

## KI-10 — Localisation au niveau zone uniquement, avec zones « inconnues »

- **Constat** : pas de coordonnées GPS, seulement `PULocationID` / `DOLocationID` (zones TLC de 1 à 263). Les identifiants **264** (zone inconnue) et **265** (hors de New York) existent aussi.
- **Impact M2** : jointure nécessaire avec la table de correspondance des zones TLC (`taxi_zone_lookup.csv`) pour obtenir arrondissement et nom de zone ; exclure 264 et 265 des analyses géographiques.

## KI-11 — Colonnes TLC non conservées

- **Constat** : pour garder un schéma stable, le pipeline ne conserve que 10 colonnes métier + `year`/`month`. Sont notamment **écartées** : `VendorID`, `RatecodeID`, `store_and_fwd_flag`, `payment_type`, `extra`, `mta_tax`, `tolls_amount`, `improvement_surcharge`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee`.
- **Impact M2** : `total_amount` ≠ `fare_amount + tip_amount` (les frais et taxes manquants expliquent l'écart). Pour les ajouter, modifier la liste `KEEP` dans `ingestion/ingest_nyc_taxis.py` puis relancer.

## KI-12 — Péage de congestion de Manhattan à partir de janvier 2025

- **Constat** : depuis le 5 janvier 2025, un péage de congestion s'applique dans le sud de Manhattan. La TLC l'enregistre dans une nouvelle colonne `cbd_congestion_fee`, **non conservée** par le pipeline (KI-11). Ce péage est en revanche **inclus** dans `total_amount`.
- **Impact M2** : rupture dans l'évolution de `total_amount` début 2025 ; comparaisons avec 2024 à faire avec précaution. C'est aussi un angle d'analyse intéressant (effet du péage sur les trajets).

## KI-13 — Pas de flux temps réel

- **Constat** : la TLC publie un fichier par mois, avec un délai de plusieurs semaines. Il n'existe pas de flux temps réel.
- **Impact M2** : le traitement en streaming devra être **simulé** (rejeu des fichiers mensuels).

## KI-14 — Fichiers sources susceptibles d'être republiés

- **Constat** : la TLC peut corriger et republier un fichier mensuel déjà diffusé.
- **Traitement M1** : un fichier présent dans le cache (`data/cache/`) n'est **pas** re-téléchargé.
- **Recommandation** : pour récupérer la dernière version d'un mois, supprimer son fichier dans `data/cache/` puis relancer l'ingestion. La date de l'ingestion figure dans `extracted_at_utc` du MANIFEST.

## KI-15 — Téléchargement lent ou bloqué depuis le réseau d'entreprise

- **Constat** : depuis le réseau d'entreprise, le proxy ralentit fortement (voire bloque) le téléchargement des fichiers TLC (~50 Mo par mois).
- **Stratégie retenue** : téléchargements en parallèle (`download_workers` dans `config/sources.yml`), cache local, et module `truststore` pour les certificats d'entreprise. En cas de blocage, lancer l'ingestion depuis un autre réseau : grâce au cache, le téléchargement n'est à faire qu'une fois.
- **Point de vigilance** : si **aucun** mois n'a pu être téléchargé, le pipeline écrit des données **synthétiques** clairement signalées par « DONNÉES SYNTHÉTIQUES » dans `notes` du MANIFEST. Toujours vérifier ce champ avant d'utiliser le lot.

---

# Annexe — mesurer les volumes des anomalies

À lancer depuis la racine du dépôt (dans un notebook ou un script Python), puis reporter les résultats dans les sections « Volume » ci-dessus.

