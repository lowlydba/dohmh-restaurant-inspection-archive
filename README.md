<img src="assets/hero.svg" alt="dohmh-restaurant-inspection-archive: immutable daily Parquet snapshots of NYC Open Data 43nn-pn8j" width="1080">

# dohmh-restaurant-inspection-archive

[![CI](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/ci.yml/badge.svg)](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/ci.yml)
[![Daily Snapshot](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/daily-snapshot.yml/badge.svg)](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/daily-snapshot.yml)
[![Docs](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/docs.yml/badge.svg)](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/)
[![Hugging Face Dataset](https://img.shields.io/badge/Hugging%20Face-Dataset-ffd21e?logo=huggingface&logoColor=000)](https://huggingface.co/datasets/lowlydba/nyc-dohmh-restaurant-inspections)
[![Downloads](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fhuggingface.co%2Fapi%2Fdatasets%2Flowlydba%2Fnyc-dohmh-restaurant-inspections%3Fexpand%255B%255D%3DdownloadsAllTime&query=%24.downloadsAllTime&label=%F0%9F%A4%97%20downloads&color=blue)](https://huggingface.co/datasets/lowlydba/nyc-dohmh-restaurant-inspections)
[![NYC Open Data 43nn-pn8j](https://img.shields.io/badge/NYC%20Open%20Data-43nn--pn8j-4493f8)](https://data.cityofnewyork.us/d/43nn-pn8j)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Daily Parquet archive pipeline for NYC Department of Health and Mental Hygiene (DOHMH) restaurant inspection results, published on [NYC Open Data](https://data.cityofnewyork.us/d/43nn-pn8j) as dataset `43nn-pn8j`. Documentation, Python API reference, and interactive DuckDB-WASM analysis live on the [GitHub Pages site](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/).


## Quick start

```bash
uv sync --group dev
uv run dohmh-archive run --dry-run --output-dir out --json
```

This captures today's live extract into a local Parquet snapshot without credentials or uploads. See the [tutorial](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/tutorial/) for a walkthrough.

Query the latest published snapshot directly with DuckDB:

```sql
SELECT boro, grade, COUNT(DISTINCT camis) AS establishments
FROM read_parquet('hf://datasets/lowlydba/nyc-dohmh-restaurant-inspections/latest/inspections.parquet')
GROUP BY 1, 2
ORDER BY 1, 3 DESC;
```

## Documentation

The [docs site](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/) follows the [Diataxis](https://diataxis.fr/) framework:

|  | Study | Work |
| --- | --- | --- |
| **Practice** | [Tutorial](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/tutorial/)<br>Learn by capturing a first snapshot | [How-to guides](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/how-to/)<br>Recipes for queries, CSV stages, dev checks |
| **Theory** | [Explanation](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/explanation/)<br>Why the dataset is archived, data quirks | [Reference](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/reference/)<br>Layout, schema, CLI, Python API, licensing |

There is also an in-browser DuckDB-WASM [Analysis](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/analysis/) explorer.

## License and attribution

Pipeline code is MIT licensed (see [LICENSE](LICENSE)). The data comes from NYC DOHMH via [NYC Open Data](https://data.cityofnewyork.us/d/43nn-pn8j) under the [NYC Open Data Terms of Use](https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje) and is not endorsed by the City of New York. Details are in the [reference](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/reference/#attribution-and-licensing).