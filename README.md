<img src="assets/hero.svg" alt="dohmh-restaurant-inspection-archive: immutable daily Parquet snapshots of NYC Open Data 43nn-pn8j" width="1080">

# dohmh-restaurant-inspection-archive

[![CI](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/ci.yml/badge.svg)](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/ci.yml)
[![Daily Snapshot](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/daily-snapshot.yml/badge.svg)](https://github.com/lowlydba/dohmh-restaurant-inspection-archive/actions/workflows/daily-snapshot.yml)
[![Downloads](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fhuggingface.co%2Fapi%2Fdatasets%2Flowlydba%2Fnyc-dohmh-restaurant-inspections%3Fexpand%255B%255D%3DdownloadsAllTime&query=%24.downloadsAllTime&label=%F0%9F%A4%97%20downloads&color=blue)](https://huggingface.co/datasets/lowlydba/nyc-dohmh-restaurant-inspections)
[![WCAG 2 AA](https://img.shields.io/badge/WCAG%202-AA%20(pa11y)-0a7d33?logo=data%3Aimage%2Fsvg%2Bxml%3Bbase64%2CPHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0id2hpdGUiPjxjaXJjbGUgY3g9IjEyIiBjeT0iNC41IiByPSIyLjIiLz48cGF0aCBkPSJNNCA4LjJsLjQtMS43IDcuNiAxLjMgNy42LTEuMy40IDEuNy01LjUgMS4zdjRsMS45IDcuNS0xLjguNUwxMiAxNC41bC0yLjYgNi41LTEuOC0uNSAxLjktNy41di00eiIvPjwvc3ZnPg%3D%3D)](https://lowlydba.github.io/dohmh-restaurant-inspection-archive/how-to/#check-site-accessibility-in-light-and-dark-modes)
[![NYC Open Data 43nn-pn8j](https://img.shields.io/badge/NYC%20Open%20Data-43nn--pn8j-4493f8?logo=data%3Aimage%2Fsvg%2Bxml%3Bbase64%2CPHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0id2hpdGUiPjxwYXRoIGQ9Ik0yIDIxVjEyaDRWOGgzVjNoMnY1aDJWNWg0djdoNXY5eiIvPjwvc3ZnPg%3D%3D)](https://data.cityofnewyork.us/d/43nn-pn8j)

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