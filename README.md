# dohmh-restaurant-inspection-archive

Daily Parquet archive pipeline for NYC Department of Health and Mental Hygiene (DOHMH) restaurant inspection results, published on [NYC Open Data](https://data.cityofnewyork.us/d/43nn-pn8j) as dataset `43nn-pn8j`.

## Why archive this dataset

NYC Open Data refreshes `43nn-pn8j` daily and overwrites the table in place. Closed restaurants drop out of the feed over time, and dismissed violations disappear after adjudication, which makes the live endpoint unreliable for longitudinal work. DOHMH states in its own dataset notes that the live table is not suited for historical analysis, and the [NYC Open Data Terms of Use](https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje) note that "Older versions of data sets will not be retained."

This project downloads the daily CSV and Socrata view metadata, validates the schema and row bounds, converts each capture to a Zstd-compressed Parquet file without altering raw semantics, and publishes immutable dated snapshots to a public Hugging Face dataset repository (with optional S3 mirroring to Source Cooperative). Offloading storage to Hugging Face keeps the Git repository small while making every daily snapshot queryable over HTTP with DuckDB or PyArrow.

## Downstream analysis ideas

Pairing earlier historical dumps with this daily archive supports analysis that the live NYC Open Data table cannot answer on its own:

- Neighborhood timeline maps: track restaurant density, letter-grade distributions, and cuisine mix across NTAs, ZIP codes, or council districts over time, optionally grouping raw `cuisine_description` labels into a lighter cuisine taxonomy.
- Opening and closing inference: estimate establishment lifecycles by watching when each `camis` identifier first appears (often with `inspection_date = 1900-01-01` right after permitting) and when that identifier drops out of subsequent snapshots. These bounds approximate active presence in DOHMH records rather than exact legal open or close dates, since permit processing and inactivity removals lag real-world openings and closures.

## Archive layout

Published snapshots follow one layout on both Hugging Face and any Source Cooperative mirror:

- `latest/inspections.parquet`: copy of the newest snapshot. The Hugging Face Dataset Card YAML exposes only this file under the default config so the Dataset Viewer does not concatenate every daily snapshot into a duplicated table.
- `snapshots/record_date=YYYY-MM-DD/inspections.parquet`: immutable Hive-partitioned daily snapshots compressed with Zstd.
- `snapshots/record_date=YYYY-MM-DD/metadata.json`: row counts, distinct establishment count, SHA-256 checksums, null counts, sentinel counts, and Socrata view metadata for that capture.
- `manifest.json`: chronological index of all archived snapshots, used for change detection so unchanged runs skip uploading.
- `README.md`: generated Dataset Card rendered from `src/dohmh_archive/templates/dataset_card.md.tmpl`.

## Querying with DuckDB

Replace `<hf-repo-id>` with the published Hugging Face dataset repository (for example `lowlydba/nyc-dohmh-restaurant-inspections`).

Query the latest snapshot directly over HTTP:

```sql
SELECT
  boro,
  grade,
  COUNT(*) AS violation_rows,
  COUNT(DISTINCT camis) AS establishments
FROM read_parquet('hf://datasets/<hf-repo-id>/latest/inspections.parquet')
GROUP BY 1, 2
ORDER BY 1, 4 DESC;
```

Estimate observed presence windows across daily snapshots using Hive partitioning:

```sql
WITH seen AS (
  SELECT
    camis,
    ANY_VALUE(dba) AS dba,
    ANY_VALUE(boro) AS boro,
    MIN(record_date) AS first_seen,
    MAX(record_date) AS last_seen,
    BOOL_OR(inspection_date = DATE '1900-01-01') AS observed_pre_inspection
  FROM read_parquet(
    'hf://datasets/<hf-repo-id>/snapshots/record_date=*/inspections.parquet',
    hive_partitioning = true
  )
  GROUP BY camis
),
bounds AS (
  SELECT MAX(last_seen) AS archive_head FROM seen
)
SELECT
  seen.camis,
  seen.dba,
  seen.boro,
  seen.first_seen,
  seen.last_seen,
  seen.observed_pre_inspection,
  seen.last_seen < bounds.archive_head AS dropped_before_latest
FROM seen, bounds
ORDER BY seen.last_seen DESC
LIMIT 25;
```

## Schema and known data quirks

The pipeline maps the 27 user-facing Socrata CSV headers to their canonical snake_case Socrata `fieldName` identifiers and omits Socrata's computed region columns (`:@computed_region_*` do not appear in the CSV export).

| Column | Parquet type | Notes |
| --- | --- | --- |
| `camis` | `string` | Establishment identifier, non-null |
| `dba` | `string` | Doing-business-as name |
| `boro`, `building`, `street` | `string` | Address fields |
| `zipcode`, `phone` | `string` | Kept as strings to preserve leading zeros |
| `cuisine_description` | `string` | Raw DOHMH cuisine label |
| `inspection_date` | `date32` | `1900-01-01` marks permitted, uninspected venues |
| `action`, `violation_code`, `violation_description` | `string` | Inspection outcome and violation text |
| `critical_flag`, `grade`, `inspection_type` | `string` | Criticality, letter grade, and inspection category |
| `score` | `int32` | Violation points |
| `grade_date` | `date32` | Date a letter grade took effect |
| `record_date` | `date32` | Date DOHMH generated the extract, non-null |
| `latitude`, `longitude` | `float64` | `0.0, 0.0` preserved verbatim when geocoding fails |
| `community_board`, `council_district`, `census_tract` | `string` | Geographic codes, leading zeros preserved |
| `bin`, `bbl`, `nta` | `string` | NYC building and neighborhood identifiers |
| `location` | `string` | Raw WKT point string from Socrata |

Keep these DOHMH behaviors in mind when querying the archive:

- One row per violation: inspections with multiple violations produce multiple rows for the same establishment and inspection date, while inspections with zero violations produce a single row with null violation columns.
- Uninspected sentinel date: newly permitted establishments with no completed inspection carry `1900-01-01` as their inspection date. The pipeline preserves this value verbatim.
- Zero coordinates: geocoding failures occasionally emit `0.0` for latitude and longitude instead of nulls. The pipeline preserves those zeroes verbatim and records their count in metadata.json.
- Leading zeros: identifier and geographic code columns in the schema table stay strings so leading zeros survive round-trips.
- Literal tokens: only empty CSV fields become null, so literal text like `"N/A"` in a business name stays a string.
- Grading pause and adjudication: per DOHMH documentation (`About_NYC_Restaurant_Inspection_Data_on_NYC_OpenData_050222.docx`), DOHMH paused letter grading from 2020-03-17 through 2021-07-19, and inspection scores reflect post-adjudication totals once adjudicated (pre-adjudication totals otherwise).

## CLI usage

The `dohmh-archive` CLI is the primary interface for both local runs and GitHub Actions. Install dependencies with uv:

```bash
uv sync --group dev --extra mirror
```

Run the full pipeline locally in dry-run mode against live NYC Open Data without any credentials:

```bash
uv run dohmh-archive run --dry-run --output-dir out --json
```

Inspect a staged snapshot directory or Parquet file:

```bash
uv run dohmh-archive inspect out/snapshots/record_date=2026-12-04
```

Other subcommands support working step by step:

- `uv run dohmh-archive fetch --output-dir data`: download raw CSV and Socrata view metadata only.
- `uv run dohmh-archive snapshot --csv data/source.csv --output-dir out`: validate and convert a local CSV into Parquet, metadata.json, manifest.json, latest/inspections.parquet, and README.md.
- `uv run dohmh-archive publish out/snapshots/record_date=YYYY-MM-DD --hf-repo-id <owner/repo>`: upload an already-built snapshot directory to Hugging Face and an optional Source Cooperative S3 URI.

Validation defaults (`--min-rows 200000`, `--max-rows 1000000`, `--min-distinct-camis 20000`) guard against truncated Socrata exports and can be overridden on the command line for small test fixtures or historical backfills.

## Automation and CI

Three GitHub Actions workflows live under `.github/workflows/`:

- `ci.yml`: runs Ruff lint and format checks, `ty check`, and `pytest` across Python 3.11, 3.12, and 3.13 with StepSecurity Harden-Runner enabled, then aggregates job results into one check with [lowlydba/are-we-good](https://github.com/lowlydba/are-we-good).
- `daily-snapshot.yml`: runs daily at 13:30 UTC (and on manual `workflow_dispatch` with `dry_run` and `force` inputs) by calling `uv run dohmh-archive run --output-dir out --json`.
- `release.yml`: runs Python Semantic Release on pushes to main using Conventional Commits to bump `pyproject.toml`, `src/dohmh_archive/__init__.py`, `uv.lock`, and `CHANGELOG.md`, then publishes a GitHub Release.

Configure these repository variables and secrets before enabling scheduled publishing:

| Setting | Type | Required | Purpose |
| --- | --- | --- | --- |
| `HF_REPO_ID` | Variable | Yes | Target Hugging Face dataset repo (for example `lowlydba/nyc-dohmh-restaurant-inspections`). |
| `HF_TOKEN` | Secret | Yes | Hugging Face write token for dataset commits. |
| `SOURCE_COOP_ENABLED` | Variable | No | Set to `true` to mirror published snapshots to Source Cooperative. |
| `SOURCE_COOP_S3_URI` | Variable | When mirroring | Destination `s3://bucket/prefix` URI for Source Cooperative. |
| `SOURCE_COOP_ROLE_ARN` | Variable | Optional (OIDC) | IAM role ARN assumed via GitHub Actions OIDC. |
| `SOURCE_COOP_REGION` | Variable | Optional | AWS region for Source Cooperative uploads (defaults to `us-west-2` for OIDC). |
| `SOURCE_COOP_ENDPOINT_URL` | Variable | Optional | Custom S3-compatible endpoint URL if not using standard AWS S3 endpoints. |
| `SOURCE_COOP_ACCESS_KEY_ID` | Secret | Optional | Static S3 access key when OIDC is not configured. |
| `SOURCE_COOP_SECRET_ACCESS_KEY` | Secret | Optional | Static S3 secret key when OIDC is not configured. |

## Development

Run the full local check suite:

```bash
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run pytest
```

## Attribution and licensing

- Source: NYC Department of Health and Mental Hygiene (DOHMH), "DOHMH New York City Restaurant Inspection Results" (dataset 43nn-pn8j), available on [NYC Open Data](https://data.cityofnewyork.us/d/43nn-pn8j).
- Legal basis: NYC Admin Code § 23-502(d), as amended by Local Law 251 of 2017, makes public datasets available "without any restrictions on their use" and permits OTI/DoITT to require third-party redistributors to identify source, version, and modifications. The dataset is not dedicated under CC0, so the Hugging Face Dataset Card sets `license: other` pointing to the [NYC Open Data Terms of Use](https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje).
- Version and modifications: each archived snapshot records its record_date and UTC retrieval timestamp in metadata.json and manifest.json. Snapshots convert Socrata CSV to Zstd Parquet, normalize headers to Socrata snake_case fieldName identifiers, keep identifier and geographic code columns as strings, parse dates to date32, and preserve raw sentinel values.
- Disclaimer: this repository and its published archives are not endorsed by the City of New York. Data is provided for informational purposes under the [NYC Open Data Terms of Use](https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje) and [NYC.gov Terms of Use](https://www.nyc.gov/main/terms-of-use), with no warranty as to completeness, accuracy, or fitness for any purpose.
- Code license: pipeline code in this repository is licensed under the MIT License (see `LICENSE`).
