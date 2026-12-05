"""Canonical schema and column mappings for NYC Open Data dataset 43nn-pn8j."""

from __future__ import annotations

import datetime as dt

import pyarrow as pa

DATASET_ID = "43nn-pn8j"
DATASET_NAME = "DOHMH New York City Restaurant Inspection Results"
CSV_DOWNLOAD_URL = (
    f"https://data.cityofnewyork.us/api/views/{DATASET_ID}/rows.csv?accessType=DOWNLOAD"
)
METADATA_URL = f"https://data.cityofnewyork.us/api/views/{DATASET_ID}.json"
ROW_COUNT_URL = f"https://data.cityofnewyork.us/resource/{DATASET_ID}.json?$select=count(*)"

# Socrata CSV exports human-readable headers; map them to Socrata fieldName identifiers.
CSV_TO_CANONICAL_COLUMNS: tuple[tuple[str, str], ...] = (
    ("CAMIS", "camis"),
    ("DBA", "dba"),
    ("BORO", "boro"),
    ("BUILDING", "building"),
    ("STREET", "street"),
    ("ZIPCODE", "zipcode"),
    ("PHONE", "phone"),
    ("CUISINE DESCRIPTION", "cuisine_description"),
    ("INSPECTION DATE", "inspection_date"),
    ("ACTION", "action"),
    ("VIOLATION CODE", "violation_code"),
    ("VIOLATION DESCRIPTION", "violation_description"),
    ("CRITICAL FLAG", "critical_flag"),
    ("SCORE", "score"),
    ("GRADE", "grade"),
    ("GRADE DATE", "grade_date"),
    ("RECORD DATE", "record_date"),
    ("INSPECTION TYPE", "inspection_type"),
    ("Latitude", "latitude"),
    ("Longitude", "longitude"),
    ("Community Board", "community_board"),
    ("Council District", "council_district"),
    ("Census Tract", "census_tract"),
    ("BIN", "bin"),
    ("BBL", "bbl"),
    ("NTA", "nta"),
    ("Location", "location"),
)

REQUIRED_CSV_COLUMNS: tuple[str, ...] = tuple(src for src, _ in CSV_TO_CANONICAL_COLUMNS)

# Header names used by older Socrata exports for the same column.
LEGACY_COLUMN_ALIASES: dict[str, tuple[str, ...]] = {
    "Location": ("Location Point", "Location Point1"),
}
# Source columns older exports may lack: the 26-column layout has no Location, and the
# 18-column layout also has no geo columns. Any other omission is rejected.
_LEGACY_GEO_COLUMNS = (
    "Latitude",
    "Longitude",
    "Community Board",
    "Council District",
    "Census Tract",
    "BIN",
    "BBL",
    "NTA",
)
LEGACY_ALLOWED_MISSING_COLUMNS: tuple[frozenset[str], ...] = (
    frozenset(),
    frozenset({"Location"}),
    frozenset({*_LEGACY_GEO_COLUMNS, "Location"}),
)
CANONICAL_COLUMNS: tuple[str, ...] = tuple(dst for _, dst in CSV_TO_CANONICAL_COLUMNS)

DATE_COLUMNS: frozenset[str] = frozenset({"inspection_date", "grade_date", "record_date"})
INT_COLUMNS: frozenset[str] = frozenset({"score"})
FLOAT_COLUMNS: frozenset[str] = frozenset({"latitude", "longitude"})
STRING_COLUMNS: frozenset[str] = frozenset(
    col for col in CANONICAL_COLUMNS if col not in DATE_COLUMNS | INT_COLUMNS | FLOAT_COLUMNS
)

UNINSPECTED_SENTINEL_DATE = dt.date(1900, 1, 1)

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("camis", pa.string()),
        pa.field("dba", pa.string()),
        pa.field("boro", pa.string()),
        pa.field("building", pa.string()),
        pa.field("street", pa.string()),
        pa.field("zipcode", pa.string()),
        pa.field("phone", pa.string()),
        pa.field("cuisine_description", pa.string()),
        pa.field("inspection_date", pa.date32()),
        pa.field("action", pa.string()),
        pa.field("violation_code", pa.string()),
        pa.field("violation_description", pa.string()),
        pa.field("critical_flag", pa.string()),
        pa.field("score", pa.int32()),
        pa.field("grade", pa.string()),
        pa.field("grade_date", pa.date32()),
        pa.field("record_date", pa.date32()),
        pa.field("inspection_type", pa.string()),
        pa.field("latitude", pa.float64()),
        pa.field("longitude", pa.float64()),
        pa.field("community_board", pa.string()),
        pa.field("council_district", pa.string()),
        pa.field("census_tract", pa.string()),
        pa.field("bin", pa.string()),
        pa.field("bbl", pa.string()),
        pa.field("nta", pa.string()),
        pa.field("location", pa.string()),
    ]
)

assert tuple(PARQUET_SCHEMA.names) == CANONICAL_COLUMNS
