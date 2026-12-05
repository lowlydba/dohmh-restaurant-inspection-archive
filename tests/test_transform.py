"""Tests for CSV validation, sentinel preservation, and Parquet conversion."""

from __future__ import annotations

import csv
import datetime as dt
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from dohmh_archive.schema import CANONICAL_COLUMNS, REQUIRED_CSV_COLUMNS
from dohmh_archive.transform import ValidationConfig, ValidationError, build_snapshot

SAMPLE_ROWS: list[dict[str, str]] = [
    {
        "CAMIS": "50173113",
        "DBA": "DANIEL DORADO",
        "BORO": "Manhattan",
        "BUILDING": "20",
        "STREET": "BATTERY PLACE",
        "ZIPCODE": "00083",
        "PHONE": "6469888247",
        "CUISINE DESCRIPTION": "",
        "INSPECTION DATE": "01/01/1900",
        "ACTION": "",
        "VIOLATION CODE": "",
        "VIOLATION DESCRIPTION": "",
        "CRITICAL FLAG": "Not Applicable",
        "SCORE": "",
        "GRADE": "",
        "GRADE DATE": "",
        "RECORD DATE": "12/04/2026",
        "INSPECTION TYPE": "",
        "Latitude": "40.704945203679",
        "Longitude": "-74.017467381633",
        "Community Board": "101",
        "Council District": "01",
        "Census Tract": "031704",
        "BIN": "1084397",
        "BBL": "1000160003",
        "NTA": "MN25",
        "Location": "POINT (-74.017467381633 40.704945203679)",
    },
    {
        "CAMIS": "50136509",
        "DBA": "N/A",
        "BORO": "Manhattan",
        "BUILDING": "",
        "STREET": "PENN STATION",
        "ZIPCODE": "10121",
        "PHONE": "6463604266",
        "CUISINE DESCRIPTION": "Coffee/Tea",
        "INSPECTION DATE": "10/21/2024",
        "ACTION": "Violations were cited in the following area(s).",
        "VIOLATION CODE": "06F",
        "VIOLATION DESCRIPTION": "Wiping cloths not stored clean\nand dry between uses.",
        "CRITICAL FLAG": "Critical",
        "SCORE": "16",
        "GRADE": "B",
        "GRADE DATE": "10/21/2024",
        "RECORD DATE": "12/04/2026",
        "INSPECTION TYPE": "Cycle Inspection / Initial Inspection",
        "Latitude": "0",
        "Longitude": "0",
        "Community Board": "",
        "Council District": "",
        "Census Tract": "",
        "BIN": "",
        "BBL": "",
        "NTA": "",
        "Location": "",
    },
]


def _write_csv(
    path: Path,
    rows: list[dict[str, str]],
    *,
    fieldnames: list[str] | None = None,
) -> Path:
    cols = fieldnames if fieldnames is not None else list(REQUIRED_CSV_COLUMNS)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=cols)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: row.get(k, "") for k in cols})
    return path


def test_build_snapshot_preserves_types_leading_zeros_and_sentinels(tmp_path: Path) -> None:
    csv_path = _write_csv(tmp_path / "source.csv", SAMPLE_ROWS)
    out_dir = tmp_path / "out"

    result = build_snapshot(
        csv_path,
        out_dir,
        validation=ValidationConfig(min_rows=1, max_rows=100, min_distinct_camis=1),
    )

    assert result.record_date == "2026-12-04"
    assert result.row_count == 2
    assert result.distinct_camis == 2
    assert (
        result.parquet_path
        == out_dir / "snapshots" / "record_date=2026-12-04" / "inspections.parquet"
    )
    assert result.metadata_path.exists()

    table = pq.read_table(result.parquet_path)
    assert tuple(table.column_names) == CANONICAL_COLUMNS

    rows = table.to_pylist()
    assert rows[0]["camis"] == "50173113"
    assert rows[0]["zipcode"] == "00083"
    assert rows[0]["council_district"] == "01"
    assert rows[0]["census_tract"] == "031704"
    assert rows[0]["inspection_date"] == dt.date(1900, 1, 1)
    assert rows[0]["record_date"] == dt.date(2026, 12, 4)
    assert rows[0]["score"] is None
    assert rows[0]["cuisine_description"] is None

    # Literal "N/A" DBA, multiline violation description, and 0/0 coordinates survive untouched.
    assert rows[1]["dba"] == "N/A"
    assert (
        rows[1]["violation_description"] == "Wiping cloths not stored clean\nand dry between uses."
    )
    assert rows[1]["score"] == 16
    assert rows[1]["grade_date"] == dt.date(2024, 10, 21)
    assert rows[1]["latitude"] == 0.0
    assert rows[1]["longitude"] == 0.0

    metadata = json.loads(result.metadata_path.read_text(encoding="utf-8"))
    assert metadata["uninspected_sentinel_rows"] == 1
    assert metadata["zero_coordinate_rows"] == 1
    assert metadata["min_inspection_date"] == "2024-10-21"
    assert metadata["max_inspection_date"] == "2024-10-21"
    assert metadata["parquet"]["compression"] == "zstd"


def test_missing_required_column_fails_validation(tmp_path: Path) -> None:
    cols = [col for col in REQUIRED_CSV_COLUMNS if col != "CAMIS"]
    csv_path = _write_csv(tmp_path / "missing.csv", SAMPLE_ROWS, fieldnames=cols)

    with pytest.raises(ValidationError, match="Missing required CSV columns"):
        build_snapshot(
            csv_path,
            tmp_path / "out",
            validation=ValidationConfig(min_rows=1, max_rows=100, min_distinct_camis=1),
        )


def test_extra_source_column_recorded_without_mutating_schema(tmp_path: Path) -> None:
    cols = [*REQUIRED_CSV_COLUMNS, "EXTRA_COL"]
    rows = [{**row, "EXTRA_COL": "ignored"} for row in SAMPLE_ROWS]
    csv_path = _write_csv(tmp_path / "extra.csv", rows, fieldnames=cols)

    result = build_snapshot(
        csv_path,
        tmp_path / "out",
        validation=ValidationConfig(min_rows=1, max_rows=100, min_distinct_camis=1),
    )

    table = pq.read_table(result.parquet_path)
    assert tuple(table.column_names) == CANONICAL_COLUMNS
    assert result.metadata["source"]["unexpected_source_columns"] == ["EXTRA_COL"]


def test_row_count_bounds_enforced(tmp_path: Path) -> None:
    csv_path = _write_csv(tmp_path / "small.csv", SAMPLE_ROWS)

    with pytest.raises(ValidationError, match="outside allowed bounds"):
        build_snapshot(
            csv_path,
            tmp_path / "out",
            validation=ValidationConfig(min_rows=10, max_rows=100, min_distinct_camis=1),
        )


def test_invalid_date_fails_validation(tmp_path: Path) -> None:
    bad_rows = [{**SAMPLE_ROWS[0], "INSPECTION DATE": "not-a-date"}]
    csv_path = _write_csv(tmp_path / "bad_date.csv", bad_rows)

    with pytest.raises(ValidationError, match="Invalid MM/DD/YYYY date value"):
        build_snapshot(
            csv_path,
            tmp_path / "out",
            validation=ValidationConfig(min_rows=1, max_rows=100, min_distinct_camis=1),
        )


def test_null_camis_fails_validation(tmp_path: Path) -> None:
    bad_rows = [{**SAMPLE_ROWS[0], "CAMIS": ""}]
    csv_path = _write_csv(tmp_path / "null_camis.csv", bad_rows)

    with pytest.raises(ValidationError, match="null values in required column 'camis'"):
        build_snapshot(
            csv_path,
            tmp_path / "out",
            validation=ValidationConfig(min_rows=1, max_rows=100, min_distinct_camis=1),
        )
