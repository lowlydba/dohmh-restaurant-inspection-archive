<img src="assets/hero.svg" alt="dohmh-restaurant-inspection-archive: immutable daily Parquet snapshots of NYC Open Data 43nn-pn8j" width="1080">

# dohmh-restaurant-inspection-archive

[![CI](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/ci.yml/badge.svg)](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/ci.yml)
[![Daily Snapshot](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/daily-snapshot.yml/badge.svg)](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/daily-snapshot.yml)
[![Docs](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/docs.yml/badge.svg)](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/)
[![Hugging Face Dataset](https://img.shields.io/badge/Hugging%20Face-Dataset-ffd21e?logo=huggingface&logoColor=000)](https://huggingface.co/datasets/lowlydba/nyc-dohmh-restaurant-inspections)
[![NYC Open Data 43nn-pn8j](https://img.shields.io/badge/NYC%20Open%20Data-43nn--pn8j-4493f8)](https://data.cityofnewyork.us/d/43nn-pn8j)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Daily Parquet archive pipeline for NYC Department of Health and Mental Hygiene (DOHMH) restaurant inspection results, published on [NYC Open Data](https://data.cityofnewyork.us/d/43nn-pn8j) as dataset `43nn-pn8j`. Documentation, Python API reference, and interactive DuckDB-WASM analysis live on the [GitHub Pages site](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/).

## Table of Contents <!-- omit in toc -->

- [Tutorial](#tutorial)
- [How-to Guides](#how-to-guides)
  - [Query the archive with DuckDB](#query-the-archive-with-duckdb)
  - [Work step by step with local CSV files](#work-step-by-step-with-local-csv-files)
  - [Run local development checks](#run-local-development-checks)
- [Reference](#reference)
  - [Archive layout](#archive-layout)
  - [Schema](#schema)
  - [CLI commands](#cli-commands)
  - [Attribution and licensing](#attribution-and-licensing)
- [Explanation](#explanation)
  - [Why archive this dataset](#why-archive-this-dataset)
  - [Downstream analysis ideas](#downstream-analysis-ideas)
  - [Known data quirks](#known-data-quirks)

## Tutorial

Run one local dry-run capture against live NYC Open Data without any credentials or uploads.

1. Install dependencies with uv:

   ```bash
   uv sync --group dev
   ```

2. Fetch, validate, and convert today's live extract into a staged Parquet snapshot:

   ```bash
   uv run dohmh-archive run --dry-run --output-dir out --json
   ```

   Progress logs stream to stderr while the structured summary prints to stdout. The command writes a Zstd-compressed Parquet file, metadata.json, manifest.json, latest/inspections.parquet, and a rendered Hugging Face Dataset Card under the output directory.

3. Inspect the generated snapshot directory (replace the date with the `record_date` printed above):

   ```bash
   uv run dohmh-archive inspect out/snapshots/record_date=2026-12-04
   ```

## How-to Guides

### Query the archive with DuckDB

Replace `<hf-repo-id>` with the published Hugging Face dataset repository (for example lowlydba/nyc-dohmh-restaurant-inspections).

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

### Work step by step with local CSV files

Download the raw CSV and Socrata view metadata without converting:

```bash
uv run dohmh-archive fetch --output-dir data
```

Convert a local CSV into a staged archive directory (override row-count bounds when testing small fixtures or historical backfills):

```bash
uv run dohmh-archive snapshot --csv data/source.csv --output-dir out --min-rows 1 --min-distinct-camis 1
```

Upload an already-built snapshot directory to Hugging Face (`--source-coop-s3-uri` is also available for a potential future Source Cooperative S3 mirror, not currently enabled):

```bash
uv run dohmh-archive publish out/snapshots/record_date=2026-12-04 --hf-repo-id lowlydba/nyc-dohmh-restaurant-inspections
```

Backfill historical Wayback Machine captures (one-time, maintainer use). Each capture is checked against the SHA-256 in `wayback_manifest.json`, converted with nulls for columns the older exports lacked, and published under its own `record_date`. Backfills never change `latest/inspections.parquet`, and a capture that is not older than the archived latest snapshot is refused. A trailing Socrata error body left by a truncated export is stripped; other malformed rows fail the capture. The row-count minimum defaults to 150,000 (one capture has 198,654 rows). `HF_REPO_ID` is ignored, and omitting `--hf-repo-id` builds locally only:

```bash
uv run dohmh-archive backfill path/to/wayback_manifest.json --hf-repo-id lowlydba/nyc-dohmh-restaurant-inspections --dry-run
```

### Run local development checks

Run the same lint, format, typecheck, and test checks that run in CI:

```bash
uv run ruff check .
uv run ruff format --check .
uv run ty check
uv run zizmor --persona pedantic --offline .
uv run pytest
```

### Check site accessibility in light and dark modes

CI runs pa11y-ci (WCAG2AA) against the rendered site in both color schemes. To reproduce locally, render the site, serve it on port 8080, and run each config:

```bash
uv sync --locked --no-dev --group docs
cd docs && uv run quartodoc build && quarto render && cd ..
python -m http.server 8080 --directory docs/_site &
npx pa11y-ci@4.1.1 --config .pa11y/light.json
npx pa11y-ci@4.1.1 --config .pa11y/dark.json
```

The dark config clicks the Quarto color-scheme toggle before testing. Both configs ignore four rules that fire on markup Quarto and Observable Inputs generate: duplicate ids from the dual-theme stylesheets, empty toggle anchors, the icon-only navbar link, and forms without a submit button.

## Reference

### Archive layout

Published snapshots on Hugging Face use this layout (any potential future S3 mirror would match it):

- `latest/inspections.parquet`: copy of the newest snapshot. The Hugging Face Dataset Card YAML exposes only this file under the default config so the Dataset Viewer does not concatenate every daily snapshot into a duplicated table.
- `snapshots/record_date=YYYY-MM-DD/inspections.parquet`: immutable Hive-partitioned daily snapshots compressed with Zstd.
- `snapshots/record_date=YYYY-MM-DD/metadata.json`: row counts, distinct establishment count, SHA-256 checksums, null counts, sentinel counts, and Socrata view metadata for that capture.
- `manifest.json`: chronological index of all archived snapshots, used for change detection so unchanged runs skip uploading.
- README.md: generated Dataset Card rendered from `src/dohmh_archive/templates/dataset_card.md.tmpl`.

### Schema

The pipeline maps the 27 user-facing Socrata CSV headers to canonical snake_case Socrata `fieldName` identifiers and omits Socrata's computed region columns (`:@computed_region_*` do not appear in the CSV export).

| Column | Parquet type | Notes |
| --- | --- | --- |
| camis | string | Establishment identifier, non-null |
| dba | string | Doing-business-as name |
| boro, building, street | string | Address fields |
| zipcode, phone | string | Kept as strings to preserve leading zeros |
| cuisine_description | string | Raw DOHMH cuisine label |
| inspection_date | date32 | 1900-01-01 marks permitted, uninspected venues |
| action, violation_code, violation_description | string | Inspection outcome and violation text |
| critical_flag, grade, inspection_type | string | Criticality, letter grade, and inspection category |
| score | int32 | Violation points |
| grade_date | date32 | Date a letter grade took effect |
| record_date | date32 | Date DOHMH generated the extract, non-null |
| latitude, longitude | float64 | 0.0, 0.0 preserved verbatim when geocoding fails |
| community_board, council_district, census_tract | string | Geographic codes, leading zeros preserved |
| bin, bbl, nta | string | NYC building and neighborhood identifiers |
| location | string | Raw WKT point string from Socrata |

### CLI commands

The `dohmh-archive` CLI accepts global `-v`/`--verbose` and `-q`/`--quiet` flags (progress logs write to stderr) and every subcommand accepts `--json` for structured stdout output:

| Subcommand | Purpose | Key flags |
| --- | --- | --- |
| run | Fetch (or read local CSV), validate, convert, and publish | --dry-run, --force, --csv, --output-dir, --keep-csv |
| fetch | Download raw CSV and Socrata view metadata only | --output-dir, --csv-url, --metadata-url |
| snapshot | Validate and convert a CSV into a staged archive directory | --csv, --output-dir, --force, --keep-csv |
| publish | Upload a built snapshot directory to Hugging Face and/or S3 | --hf-repo-id, --source-coop-s3-uri, --dry-run, --force |
| inspect | Print summary metadata or Parquet schema for a local snapshot | (positional path) |

Validation defaults (`--min-rows 200000`, `--max-rows 1000000`, `--min-distinct-camis 20000`) guard against truncated Socrata exports.

### Data provenance

- Primary source: NYC Open Data. Snapshots from 2026-12-04 onward are pulled directly from it by the daily pipeline.
- Historical backfill: earlier snapshots come from third-party Internet Archive Wayback Machine captures of dataset 43nn-pn8j, not from NYC directly. Captures may be incomplete and older ones use 18- or 26-column schemas mapped onto the canonical schema.
- Cross-validation: in a snapshot's `metadata.json`, `source.csv_url` points at `data.cityofnewyork.us` for direct pulls and at `web.archive.org` for Wayback captures. `source.csv_sha256` and `source.csv_bytes` describe the raw CSV that was converted (`manifest.json` repeats them as `csv_sha256` and `csv_bytes`), so you can hash your own copy and compare; `parquet.sha256` covers the published Parquet file. The [Wayback Machine captures](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/reference/wayback-captures.html) page lists every backfilled capture with its record date, direct Wayback link, and SHA-256.

### Attribution and licensing

- Source: NYC Department of Health and Mental Hygiene (DOHMH), "DOHMH New York City Restaurant Inspection Results" (dataset 43nn-pn8j), available on [NYC Open Data](https://data.cityofnewyork.us/d/43nn-pn8j).
- Legal basis: NYC Admin Code § 23-502(d), as amended by Local Law 251 of 2017, makes public datasets available "without any restrictions on their use" and permits OTI/DoITT to require third-party redistributors to identify source, version, and modifications. The dataset is not dedicated under CC0, so the Hugging Face Dataset Card sets `license: other` pointing to the [NYC Open Data Terms of Use](https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje).
- Version and modifications: each archived snapshot records its record_date and UTC retrieval timestamp in metadata.json and manifest.json. Snapshots convert Socrata CSV to Zstd Parquet, normalize headers to Socrata snake_case fieldName identifiers, keep identifier and geographic code columns as strings, parse dates to date32, and preserve raw sentinel values.
- Disclaimer: this repository and its published archives are not endorsed by the City of New York. Data is provided for informational purposes under the [NYC Open Data Terms of Use](https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje) and [NYC.gov Terms of Use](https://www.nyc.gov/main/terms-of-use), with no warranty as to completeness, accuracy, or fitness for any purpose.
- Code license: pipeline code in this repository is licensed under the MIT License (see [LICENSE](LICENSE)).

## Explanation

### Why archive this dataset

NYC Open Data refreshes 43nn-pn8j daily and overwrites the table in place. Closed restaurants drop out of the feed over time, and dismissed violations disappear after adjudication, which makes the live endpoint unreliable for longitudinal work. DOHMH states in its own dataset notes that the live table is not suited for historical analysis, and the [NYC Open Data Terms of Use](https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje) state that "Older versions of data sets will not be retained."

This project downloads the daily CSV and Socrata view metadata, validates the schema and row bounds, converts each capture to a Zstd-compressed Parquet file without altering raw semantics, and publishes immutable dated snapshots to a public Hugging Face dataset repository (the CLI also includes S3 mirroring support for a potential future Source Cooperative mirror, not currently enabled). Offloading storage to Hugging Face keeps the Git repository small while making every daily snapshot queryable over HTTP with DuckDB or PyArrow.

### Downstream analysis ideas

Pairing earlier historical dumps with this daily archive supports analysis that the live NYC Open Data table cannot answer on its own:

- Neighborhood timeline maps: track restaurant density, letter-grade distributions, and cuisine mix across NTAs, ZIP codes, or council districts over time, optionally grouping raw cuisine_description labels into a lighter cuisine taxonomy.
- Opening and closing inference: estimate establishment lifecycles by watching when each camis identifier first appears (often with inspection_date 1900-01-01 right after permitting) and when that identifier drops out of subsequent snapshots. These bounds approximate active presence in DOHMH records rather than exact legal open or close dates, since permit processing and inactivity removals lag real-world openings and closures.

### Known data quirks

- One row per violation: inspections with multiple violations produce multiple rows for the same establishment and inspection date, while inspections with zero violations produce a single row with null violation columns.
- Uninspected sentinel date: newly permitted establishments with no completed inspection carry 1900-01-01 as their inspection date. The pipeline preserves this value verbatim.
- Zero coordinates: geocoding failures occasionally emit 0.0 for latitude and longitude instead of nulls. The pipeline preserves those zeroes verbatim and records their count in metadata.json.
- Leading zeros: identifier and geographic code columns in the schema table stay strings so leading zeros survive round-trips.
- Literal tokens: only empty CSV fields become null, so literal text like "N/A" in a business name stays a string.
- Grading pause and adjudication: per DOHMH documentation (About_NYC_Restaurant_Inspection_Data_on_NYC_OpenData_050222.docx), DOHMH paused letter grading from 2020-03-17 through 2021-07-19, and inspection scores reflect post-adjudication totals once adjudicated (pre-adjudication totals otherwise).
