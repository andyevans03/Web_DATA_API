#!/usr/bin/env python3
"""Ingestion M1 — Sujet A · Trajets de taxis NYC (TLC, Parquet CloudFront, sans auth).

Adapté de l'exemple de référence pour produire l'arborescence du contrat M1 → M2 :

    <repo>/
    ├── ingestion/ingest_nyc_taxis.py      ← ce script (autonome, aucun autre .py requis)
    ├── config/sources.yml                 ← TOUS les paramètres (aucun secret)
    ├── data/raw/nyc-taxis/year=YYYY/month=M/part-00000.parquet
    ├── data/sample/nyc-taxis.parquet      ← échantillon <= 1000 lignes
    ├── data/cache/                        ← fichiers TLC téléchargés (git-ignoré)
    ├── docs/known_issues.md
    └── MANIFEST.json

Lancement (depuis la racine du dépôt), en UNE commande :
    python ingestion/ingest_nyc_taxis.py --config config/sources.yml

Les paramètres (type de taxi, année, mois, nombre de lignes…) se changent dans
config/sources.yml, jamais dans ce fichier.

⚠ Vigilances (à reporter dans docs/known_issues.md) :
  1. Horodatages TLC = heure LOCALE de New York (naïfs) → localisés puis convertis
     en UTC. Autour des changements d'heure, certaines valeurs deviennent NaT.
  2. Les partitions year/month sont dérivées de l'heure LOCALE de pickup.
  3. Les fichiers mensuels TLC contiennent quelques trajets datés hors du mois
     (erreurs de compteur) : ils sont écartés et comptés dans le MANIFEST.
  4. Géolocalisation au niveau ZONE uniquement (PULocationID/DOLocationID).
  5. Pas de flux temps réel côté TLC → streaming simulé en M2.
"""
from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import requests
import yaml

# Réseau d'entreprise : utilise les certificats de Windows (ceux que le navigateur
# utilise) au lieu de ceux de Python. Corrige les erreurs « CERTIFICATE_VERIFY_FAILED »
# derrière un proxy qui inspecte le trafic. Nécessite : pip install truststore
try:
    import truststore
    truststore.inject_into_ssl()
except ImportError:
    pass

# Console Windows : évite les plantages d'affichage des accents (→, é…)
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8")
    except Exception:
        pass

# --------------------------------------------------------------------------- #
# Chemins du projet
# --------------------------------------------------------------------------- #
INGESTION_DIR = Path(__file__).resolve().parent      # .../ingestion
ROOT = INGESTION_DIR.parent                          # racine du dépôt

CONFIG_PATH = ROOT / "config" / "sources.yml"
SOURCE = "nyc-taxis"

# Fuseau des horodatages TLC : heure locale de New York (wall clock naïf).
TZ_NY = "America/New_York"

# Noms des colonnes d'horodatage selon le type de taxi.
DATETIME_COLS = {
    "yellow": ("tpep_pickup_datetime", "tpep_dropoff_datetime"),
    "green": ("lpep_pickup_datetime", "lpep_dropoff_datetime"),
}

# Colonnes métier conservées (schéma de sortie stable, indépendant du type).
KEEP = [
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

OUTPUT_COLUMNS = [
    "pickup_datetime_utc",
    "dropoff_datetime_utc",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "duration_min",
    "year",
    "month",
]


# --------------------------------------------------------------------------- #
# 0. Outils (repris de la bibliothèque filrouge du prof, intégrés ici)
# --------------------------------------------------------------------------- #
def download_file(url: str, dest: Path, *, retries: int = 4, backoff: float = 2.0,
                  timeout: int = 180) -> None:
    """Télécharge `url` vers `dest` en streaming (écrit au fur et à mesure, pas tout
    en mémoire), avec nouvelles tentatives sur erreurs réseau / 429 / 5xx.
    Écrit d'abord un `.part` puis renomme : un téléchargement interrompu ne laisse
    jamais un faux fichier « complet » dans le cache. Utilisable en parallèle."""
    tmp = dest.with_suffix(dest.suffix + ".part")
    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        try:
            t0 = time.monotonic()
            with requests.get(url, stream=True, timeout=timeout) as resp:
                if resp.status_code in (429, 500, 502, 503, 504):
                    raise requests.HTTPError(f"HTTP {resp.status_code} sur {resp.url}")
                resp.raise_for_status()
                with open(tmp, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1 << 20):  # 1 Mo
                        f.write(chunk)
            tmp.replace(dest)
            secs = max(time.monotonic() - t0, 0.001)
            mo = dest.stat().st_size / 1e6
            print(f"  ✓ {dest.name} : {mo:.0f} Mo en {secs:.0f} s ({mo / secs:.1f} Mo/s)", flush=True)
            return
        except requests.RequestException as exc:
            last_exc = exc
            print(f"  [essai {attempt + 1}/{retries + 1}] {dest.name} : {type(exc).__name__} : {exc}",
                  flush=True)
            if attempt < retries:
                time.sleep(backoff ** attempt)
    if tmp.exists():
        tmp.unlink()
    raise RuntimeError(f"Échec du téléchargement après {retries + 1} tentatives : {url}") from last_exc


def write_parquet_partitioned(df: pd.DataFrame, out_dir: Path, partition_cols: list[str]) -> list[Path]:
    """Écrit `df` sous out_dir/col=val/.../part-00000.parquet.
    Une partition existante est REMPLACÉE (idempotent : pas de doublons si on relance)."""
    written: list[Path] = []
    for keys, group in df.groupby(partition_cols, sort=False):
        keys = keys if isinstance(keys, tuple) else (keys,)
        sub = out_dir
        for col, val in zip(partition_cols, keys):
            sub = sub / f"{col}={val}"
        if sub.exists():
            shutil.rmtree(sub)
        sub.mkdir(parents=True, exist_ok=True)
        path = sub / "part-00000.parquet"
        group.drop(columns=partition_cols).to_parquet(path, compression="snappy", index=False)
        written.append(path)
    return written


def write_sample(df: pd.DataFrame, n: int) -> Path:
    """Échantillon versionné (<= n lignes) : data/sample/<source>.parquet."""
    out = ROOT / "data" / "sample" / f"{SOURCE}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    df.head(n).to_parquet(out, index=False)
    return out


def git_commit() -> str:
    """Identifiant court du commit Git courant (\"unknown\" hors dépôt Git)."""
    try:
        out = subprocess.run(["git", "rev-parse", "--short", "HEAD"],
                             capture_output=True, text=True, timeout=5, cwd=ROOT)
        return out.stdout.strip() or "unknown"
    except Exception:
        return "unknown"


def write_manifest(manifest: dict) -> Path:
    path = ROOT / "MANIFEST.json"
    path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return path


# --------------------------------------------------------------------------- #
# 1. Configuration
# --------------------------------------------------------------------------- #
def load_config(path: Path) -> dict:
    """Lit la section `nyc_taxis` du fichier de config (config/sources.yml par défaut)."""
    if not path.is_absolute() and not path.exists():
        path = ROOT / path
    if not path.exists():
        sys.exit(f"[ERREUR] Fichier de config introuvable : {path}")
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f)["nyc_taxis"]

    if cfg["taxi_type"] not in DATETIME_COLS:
        sys.exit(f"[ERREUR] taxi_type doit être l'un de {sorted(DATETIME_COLS)}")
    return cfg


# --------------------------------------------------------------------------- #
# 2. Collecte (téléchargement du Parquet mensuel TLC)
# --------------------------------------------------------------------------- #
def build_url(base_url: str, taxi_type: str, year: int, month: int) -> str:
    """URL prévisible du fichier mensuel TLC (pas de scraping, pas de clé)."""
    fname = f"{taxi_type}_tripdata_{year:04d}-{month:02d}.parquet"
    return f"{base_url.rstrip('/')}/{fname}"


def cache_path(cfg: dict, year: int, month: int, cache_dir: Path) -> tuple[str, Path]:
    url = build_url(cfg["base_url"], cfg["taxi_type"], year, month)
    return url, cache_dir / url.rsplit("/", 1)[-1]


def download_all(cfg: dict, periods: list[tuple[int, int]], cache_dir: Path) -> dict:
    """Phase 1 : télécharge EN PARALLÈLE tous les fichiers absents du cache.
    Renvoie {(année, mois): exception} pour les fichiers qui ont échoué."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    todo = []
    for year, month in periods:
        url, dest = cache_path(cfg, year, month, cache_dir)
        if dest.exists() and dest.stat().st_size > 0:
            continue
        todo.append((year, month, url, dest))

    print(f"[INFO] Cache : {len(periods) - len(todo)} fichier(s) déjà présent(s), "
          f"{len(todo)} à télécharger")
    if not todo:
        return {}

    workers = max(1, int(cfg.get("download_workers", 4)))
    print(f"[INFO] Téléchargement en parallèle ({workers} à la fois)…")
    t0 = time.monotonic()
    errors: dict = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(download_file, url, dest, timeout=cfg.get("timeout_s", 180)): (y, m)
            for y, m, url, dest in todo
        }
        for fut in as_completed(futures):
            try:
                fut.result()
            except Exception as exc:
                errors[futures[fut]] = exc
    print(f"[INFO] Téléchargements terminés en {(time.monotonic() - t0) / 60:.1f} min "
          f"({len(todo) - len(errors)} ok, {len(errors)} en échec)")
    return errors


def read_month(path: Path, limit: int | None) -> pd.DataFrame:
    """Lit le Parquet mensuel. `limit=None` → fichier complet ; sinon les `limit`
    premières lignes, lues par lots pour ne pas tout charger en mémoire."""
    if limit is None:
        return pd.read_parquet(path)
    pf = pq.ParquetFile(path)
    frames: list[pd.DataFrame] = []
    total = 0
    for batch in pf.iter_batches(batch_size=min(limit, 65536)):
        frames.append(batch.to_pandas())
        total += batch.num_rows
        if total >= limit:
            break
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return df.head(limit)


# --------------------------------------------------------------------------- #
# 3. Transformation (schéma de sortie contractuel)
# --------------------------------------------------------------------------- #
def transform(df: pd.DataFrame, taxi_type: str) -> pd.DataFrame:
    """Normalise le schéma TLC brut vers la sortie contractuelle.

    - dérive `duration_min` (heure locale, wall clock) ;
    - convertit pickup/dropoff en UTC (localisation NY puis tz_convert) ;
    - dérive les clés de partition `year`/`month` depuis l'heure LOCALE de pickup ;
    - force des types explicites (pas de tout-en-string).
    """
    pu_col, do_col = DATETIME_COLS[taxi_type]
    out = pd.DataFrame(index=df.index)

    pu_local = pd.to_datetime(df[pu_col])
    do_local = pd.to_datetime(df[do_col])

    out["duration_min"] = (do_local - pu_local).dt.total_seconds() / 60.0

    out["pickup_datetime_utc"] = pu_local.dt.tz_localize(
        TZ_NY, ambiguous="NaT", nonexistent="NaT"
    ).dt.tz_convert("UTC")
    out["dropoff_datetime_utc"] = do_local.dt.tz_localize(
        TZ_NY, ambiguous="NaT", nonexistent="NaT"
    ).dt.tz_convert("UTC")

    for col in KEEP:
        out[col] = df[col] if col in df.columns else pd.NA
    for col in ("passenger_count", "PULocationID", "DOLocationID"):
        out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
    for col in ("trip_distance", "fare_amount", "tip_amount", "total_amount"):
        out[col] = pd.to_numeric(out[col], errors="coerce").astype("float64")

    out["year"] = pu_local.dt.year.astype("Int64")
    out["month"] = pu_local.dt.month.astype("Int64")

    return out[OUTPUT_COLUMNS].reset_index(drop=True)


def keep_expected_month(df: pd.DataFrame, year: int, month: int) -> tuple[pd.DataFrame, int]:
    """Écarte les trajets datés hors du mois du fichier (anomalies TLC connues).
    Renvoie (df filtré, nombre de lignes écartées)."""
    mask = (df["year"] == year) & (df["month"] == month)
    return df[mask].reset_index(drop=True), int((~mask).sum())


def synthetic_df(n: int, year: int, month: int) -> pd.DataFrame:
    """Tranche SYNTHÉTIQUE (repli si AUCUN téléchargement n'a réussi).
    Clairement étiquetée comme telle dans le MANIFEST."""
    import numpy as np

    rng = np.random.default_rng(42)
    base = pd.Timestamp(year=year, month=month, day=1)
    pu_local = base + pd.to_timedelta(rng.integers(0, 28 * 24 * 60, n), unit="m")
    dur = rng.gamma(2.0, 6.0, n)
    do_local = pu_local + pd.to_timedelta(dur, unit="m")
    raw = pd.DataFrame(
        {
            "tpep_pickup_datetime": pu_local,
            "tpep_dropoff_datetime": do_local,
            "passenger_count": rng.integers(1, 5, n),
            "trip_distance": np.round(rng.gamma(2.0, 1.5, n), 2),
            "PULocationID": rng.integers(1, 264, n),
            "DOLocationID": rng.integers(1, 264, n),
            "fare_amount": np.round(5 + dur * 0.5, 2),
            "tip_amount": np.round(rng.gamma(1.5, 1.2, n), 2),
            "total_amount": np.round(8 + dur * 0.6, 2),
        }
    )
    return transform(raw, "yellow")


# --------------------------------------------------------------------------- #
# 4. Utilitaires MANIFEST
# --------------------------------------------------------------------------- #
def count_known_issues() -> int:
    """Compte les anomalies documentées dans docs/known_issues.md
    (une anomalie = un titre de niveau 2 « ## … »)."""
    path = ROOT / "docs" / "known_issues.md"
    if not path.exists():
        return 0
    return sum(1 for line in path.read_text(encoding="utf-8").splitlines()
               if line.startswith("## "))


# --------------------------------------------------------------------------- #
# 5. Pipeline principal
# --------------------------------------------------------------------------- #
def main() -> None:
    ap = argparse.ArgumentParser(description="Ingestion NYC TLC (Sujet A)")
    ap.add_argument("--config", default=str(CONFIG_PATH), help="chemin du fichier sources.yml")
    args = ap.parse_args()
    cfg = load_config(Path(args.config))
    taxi_type = cfg["taxi_type"]
    # Années : `years: [2024, 2025]` (ou l'ancien `year: 2024`)
    years = cfg.get("years", cfg.get("year"))
    years = [int(y) for y in (years if isinstance(years, list) else [years])]
    months = [int(m) for m in cfg["months"]]
    periods = [(y, m) for y in years for m in months]
    limit = cfg.get("limit")                     # None/null = fichier complet
    sample_rows = min(int(cfg.get("sample_rows", 1000)), 1000)
    cache_dir = Path(cfg.get("cache_dir") or "data/cache")
    if not cache_dir.is_absolute():
        cache_dir = ROOT / cache_dir

    raw_dir = ROOT / "data" / "raw" / SOURCE
    extracted_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    print(f"[INFO] Ingestion {taxi_type}, années {years}, mois {months} "
          f"({len(periods)} fichiers), "
          f"limite {'fichier complet' if limit is None else f'{limit} lignes/mois'}")

    # Phase 1 : téléchargements (parallèles) vers le cache
    download_errors = download_all(cfg, periods, cache_dir)

    # Phase 2 : lecture + transformation + écriture, un mois à la fois (mémoire maîtrisée)
    total_rows = 0
    total_dropped = 0
    failed: list[str] = []
    first_df: pd.DataFrame | None = None
    date_min = date_max = None

    for i, (year, month) in enumerate(periods, start=1):
        print(f"[INFO] {year}-{month:02d}  ({i}/{len(periods)})")
        try:
            if (year, month) in download_errors:
                raise download_errors[(year, month)]
            _, src = cache_path(cfg, year, month, cache_dir)
            df = transform(read_month(src, limit), taxi_type)
        except Exception as exc:
            print(f"  [WARN] mois {year}-{month:02d} ignoré : {exc}")
            if exc.__cause__ is not None:
                print(f"         cause : {type(exc.__cause__).__name__} : {exc.__cause__}")
            failed.append(f"{year}-{month:02d}")
            continue

        df, dropped = keep_expected_month(df, year, month)
        total_dropped += dropped

        # Écriture partitionnée year=…/month=… (remplace la partition si elle existe)
        write_parquet_partitioned(df, raw_dir, ["year", "month"])
        print(f"  écrit   : {len(df):,} lignes ({dropped} hors mois écartées)")

        total_rows += len(df)
        if first_df is None:
            first_df = df.head(sample_rows).copy()   # seul l'échantillon reste en mémoire
        dates = df["pickup_datetime_utc"].dropna()
        if not dates.empty:
            date_min = dates.min() if date_min is None else min(date_min, dates.min())
            date_max = dates.max() if date_max is None else max(date_max, dates.max())

    # Repli synthétique uniquement si RIEN n'a pu être téléchargé
    synthetic = False
    if first_df is None:
        if not cfg.get("synthetic_fallback", True):
            sys.exit("[ERREUR] Aucun mois téléchargé et repli synthétique désactivé.")
        print("[WARN] Aucun téléchargement réussi → tranche SYNTHÉTIQUE (non représentative)")
        synthetic = True
        n = limit or 5000
        first_df = synthetic_df(n, *periods[0])
        write_parquet_partitioned(first_df, raw_dir, ["year", "month"])
        total_rows = len(first_df)
        dates = first_df["pickup_datetime_utc"].dropna()
        date_min, date_max = dates.min(), dates.max()

    # Échantillon versionné : data/sample/nyc-taxis.parquet
    sample_path = write_sample(first_df, sample_rows)

    # MANIFEST.json à la racine
    notes = (
        f"Taxis {taxi_type}, années {years}, mois {months}. "
        f"{'Fichiers mensuels complets' if limit is None else f'{limit} premières lignes par mois'}. "
        f"{total_dropped} trajets datés hors du mois du fichier écartés. "
        "Horodatages TLC = heure locale NY convertie en UTC ; partition year/month "
        "dérivée de l'heure locale de pickup."
    )
    if failed:
        notes += f" Mois non téléchargés : {failed}."
    if synthetic:
        notes = "DONNÉES SYNTHÉTIQUES (repli hors-ligne, non représentatives). " + notes

    file_paths = [p for p in raw_dir.rglob("*") if p.is_file()]
    man = {
        "source": SOURCE,
        "subject_code": "A",
        "extracted_at_utc": extracted_at,
        "date_range": {
            "from": str(date_min.date()) if date_min is not None else "n/a",
            "to": str(date_max.date()) if date_max is not None else "n/a",
        },
        "partition_scheme": "year/month",
        "record_count": total_rows,
        "file_count": len(file_paths),
        "total_bytes": sum(p.stat().st_size for p in file_paths),
        "schema_version": "1.0",
        "ingestion_commit": git_commit(),
        "known_issues_count": count_known_issues(),
        "notes": notes,
    }
    manifest_path = write_manifest(man)

    kind = "SYNTHÉTIQUE" if synthetic else "réel"
    print(f"[OK] {total_rows:,} trajets ({kind}) -> {raw_dir.relative_to(ROOT)}")
    print(f"     période UTC : {man['date_range']}")
    print(f"     partitions  : {sorted(p.relative_to(raw_dir).as_posix() for p in raw_dir.glob('year=*/month=*'))}")
    print(f"     échantillon : {sample_path.relative_to(ROOT)}")
    print(f"     manifest    : {manifest_path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()