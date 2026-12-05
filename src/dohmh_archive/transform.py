"""Validate DOHMH CSV snapshots and convert them to Zstd-compressed Parquet."""

from __future__ import annotations

import csv
import datetime as dt
import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pa_csv
import pyarrow.parquet as pq

from dohmh_archive.fetch import sha256_file
from dohmh_archive.schema import (
    CANONICAL_COLUMNS,
    CSV_DOWNLOAD_URL,
    CSV_TO_CANONICAL_COLUMNS,
    DATASET_ID,
    DATE_COLUMNS,
    FLOAT_COLUMNS,
    INT_COLUMNS,
    LEGACY_ALLOWED_MISSING_COLUMNS,
    LEGACY_COLUMN_ALIASES,
    METADATA_URL,
    PARQUET_SCHEMA,
    REQUIRED_CSV_COLUMNS,
    UNINSPECTED_SENTINEL_DATE,
)

type ArrowColumn = pa.Array[Any] | pa.ChunkedArray[Any]

logger = logging.getLogger(__name__)

DEFAULT_MIN_ROWS = 200_000
DEFAULT_MAX_ROWS = 1_000_000
DEFAULT_MIN_DISTINCT_CAMIS = 20_000


class ValidationError(ValueError):
    """Raised when a downloaded CSV violates schema or sanity checks."""


@dataclass(frozen=True)
class ValidationConfig:
    """Row-count and establishment-count bounds enforced during CSV validation.

    Attributes:
        min_rows: Minimum allowed number of data rows.
        max_rows: Maximum allowed number of data rows.
        min_distinct_camis: Minimum allowed number of distinct ``camis`` values.

    Examples:
        >>> from dohmh_archive.transform import ValidationConfig
        >>> ValidationConfig(min_rows=1, min_distinct_camis=1).max_rows
        1000000
    """

    min_rows: int = DEFAULT_MIN_ROWS
    max_rows: int = DEFAULT_MAX_ROWS
    min_distinct_camis: int = DEFAULT_MIN_DISTINCT_CAMIS


@dataclass(frozen=True)
class SnapshotBuildResult:
    """Paths, checksums, and summary statistics produced by ``build_snapshot``.

    Attributes:
        record_date: ``YYYY-MM-DD`` record date of the snapshot.
        parquet_path: Path to the written ``inspections.parquet``.
        metadata_path: Path to the written ``metadata.json``.
        parquet_sha256: Hex SHA-256 digest of the Parquet file.
        parquet_bytes: Size of the Parquet file in bytes.
        csv_sha256: Hex SHA-256 digest of the source CSV.
        csv_bytes: Size of the source CSV in bytes.
        row_count: Number of rows in the snapshot.
        distinct_camis: Number of distinct ``camis`` identifiers.
        metadata: Parsed contents of ``metadata.json``.
    """

    record_date: str
    parquet_path: Path
    metadata_path: Path
    parquet_sha256: str
    parquet_bytes: int
    csv_sha256: str
    csv_bytes: int
    row_count: int
    distinct_camis: int
    metadata: dict[str, Any]


def load_snapshot_result(snapshot_dir: Path) -> SnapshotBuildResult:
    """Load an existing staged snapshot directory containing Parquet and metadata.json.

    Args:
        snapshot_dir: Directory holding ``inspections.parquet`` and ``metadata.json``.

    Returns:
        A ``SnapshotBuildResult`` rebuilt from the metadata, with the Parquet
        checksum and size recomputed from disk.

    Raises:
        FileNotFoundError: If either file is missing.
        KeyError: If ``metadata.json`` lacks ``record_date``, ``row_count``, or
            ``distinct_camis``.
    """
    parquet_path = snapshot_dir / "inspections.parquet"
    metadata_path = snapshot_dir / "metadata.json"
    if not parquet_path.exists():
        raise FileNotFoundError(f"Missing Parquet file: {parquet_path}")
    if not metadata_path.exists():
        raise FileNotFoundError(f"Missing metadata file: {metadata_path}")

    metadata: dict[str, Any] = json.loads(metadata_path.read_text(encoding="utf-8"))
    parquet_sha256, parquet_bytes = sha256_file(parquet_path)
    source = metadata.get("source", {})
    return SnapshotBuildResult(
        record_date=str(metadata["record_date"]),
        parquet_path=parquet_path,
        metadata_path=metadata_path,
        parquet_sha256=parquet_sha256,
        parquet_bytes=parquet_bytes,
        csv_sha256=str(source.get("csv_sha256", "")),
        csv_bytes=int(source.get("csv_bytes", 0)),
        row_count=int(metadata["row_count"]),
        distinct_camis=int(metadata["distinct_camis"]),
        metadata=metadata,
    )


def _inspect_csv_header(
    csv_path: Path, *, allow_legacy_schema: bool = False
) -> tuple[list[str], list[str], dict[str, str]]:
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValidationError("CSV file is empty") from exc

    if len(set(header)) != len(header):
        seen: set[str] = set()
        duplicates: list[str] = []
        for col in header:
            if col in seen:
                duplicates.append(col)
            else:
                seen.add(col)
        raise ValidationError(f"Duplicate CSV header columns: {duplicates}")

    # Maps each canonical source header to the header actually present in the file.
    resolved: dict[str, str] = {}
    for src in REQUIRED_CSV_COLUMNS:
        if src in header:
            resolved[src] = src
        elif allow_legacy_schema:
            alias = next((a for a in LEGACY_COLUMN_ALIASES.get(src, ()) if a in header), None)
            if alias is not None:
                resolved[src] = alias

    missing = [col for col in REQUIRED_CSV_COLUMNS if col not in resolved]
    if missing and not allow_legacy_schema:
        raise ValidationError(f"Missing required CSV columns: {missing}")
    if missing and frozenset(missing) not in LEGACY_ALLOWED_MISSING_COLUMNS:
        raise ValidationError(f"Missing required CSV columns: {missing}")
    if missing:
        logger.warning("Legacy CSV schema: columns absent from source become nulls: %s", missing)

    used = set(resolved.values())
    unexpected = [col for col in header if col not in used]
    if unexpected:
        logger.warning("Unexpected extra CSV columns ignored in v1 schema: %s", unexpected)

    return header, unexpected, resolved


def _trim_or_null(column: pa.ChunkedArray[Any]) -> ArrowColumn:
    trimmed = pc.utf8_trim_whitespace(column)
    is_empty = pc.equal(trimmed, pa.scalar("", type=pa.string()))
    return pc.if_else(is_empty, pa.scalar(None, type=pa.string()), trimmed)


def _parse_date_column(column: pa.ChunkedArray[Any], column_name: str) -> ArrowColumn:
    cleaned = _trim_or_null(column)
    try:
        parsed_ts = pc.strptime(cleaned, format="%m/%d/%Y", unit="s", error_is_null=False)
        return pc.cast(parsed_ts, pa.date32())
    except pa.ArrowInvalid as exc:
        raise ValidationError(
            f"Invalid MM/DD/YYYY date value in column '{column_name}': {exc}"
        ) from exc


def _parse_int_column(column: pa.ChunkedArray[Any], column_name: str) -> ArrowColumn:
    cleaned = _trim_or_null(column)
    try:
        return pc.cast(cleaned, pa.int32())
    except pa.ArrowInvalid as exc:
        raise ValidationError(f"Invalid integer value in column '{column_name}': {exc}") from exc


def _parse_float_column(column: pa.ChunkedArray[Any], column_name: str) -> ArrowColumn:
    cleaned = _trim_or_null(column)
    try:
        return pc.cast(cleaned, pa.float64())
    except pa.ArrowInvalid as exc:
        raise ValidationError(f"Invalid float value in column '{column_name}': {exc}") from exc


def load_and_validate_csv(
    csv_path: Path,
    *,
    validation: ValidationConfig | None = None,
    allow_legacy_schema: bool = False,
) -> tuple[pa.Table, list[str]]:
    """Read a DOHMH CSV, cast columns to the canonical Arrow schema, and enforce bounds.

    Args:
        csv_path: Path to a Socrata CSV export with the required header columns.
        validation: Row and establishment bounds. Defaults to ``ValidationConfig()``.
        allow_legacy_schema: Accept the older 18- and 26-column exports, with missing
            columns read as nulls, and the historical ``Location Point`` header names.
            Wayback Machine backfills set this.

    Returns:
        A ``(table, unexpected_columns)`` tuple: the table uses the canonical
        Parquet schema, and the list names extra CSV columns that were ignored.

    Raises:
        ValidationError: If the CSV is empty, has duplicate or missing columns,
            cannot be parsed, has values that fail type casts, has null ``camis``
            or ``record_date`` values, or violates the row or distinct ``camis`` bounds.
            With ``allow_legacy_schema``, also raised if the missing columns are not one
            of the known legacy layouts.
    """
    cfg = validation or ValidationConfig()
    logger.info("Reading and validating CSV %s", csv_path)
    _, unexpected_columns, resolved = _inspect_csv_header(
        csv_path, allow_legacy_schema=allow_legacy_schema
    )

    # Read every required column as raw string with only "" treated as null so
    # leading zeros and literal tokens like "N/A" or "None" stay intact.
    read_options = pa_csv.ReadOptions(encoding="utf8", block_size=16 * 1024 * 1024)
    parse_options = pa_csv.ParseOptions(newlines_in_values=True)
    present = list(resolved.values())
    convert_options = pa_csv.ConvertOptions(
        column_types={col: pa.string() for col in present},
        include_columns=present,
        null_values=[""],
        strings_can_be_null=True,
        quoted_strings_can_be_null=True,
    )

    try:
        raw_table = pa_csv.read_csv(
            csv_path,
            read_options=read_options,
            parse_options=parse_options,
            convert_options=convert_options,
        )
    except pa.ArrowInvalid as exc:
        raise ValidationError(f"Failed to parse CSV '{csv_path}': {exc}") from exc

    row_count = raw_table.num_rows
    if row_count < cfg.min_rows or row_count > cfg.max_rows:
        raise ValidationError(
            f"Row count {row_count} is outside allowed bounds [{cfg.min_rows}, {cfg.max_rows}]"
        )

    arrays: list[ArrowColumn] = []
    for src_name, dst_name in CSV_TO_CANONICAL_COLUMNS:
        if src_name in resolved:
            col = raw_table[resolved[src_name]]
        else:
            col = pa.chunked_array([pa.nulls(row_count, type=pa.string())])
        if dst_name in DATE_COLUMNS:
            arrays.append(_parse_date_column(col, dst_name))
        elif dst_name in INT_COLUMNS:
            arrays.append(_parse_int_column(col, dst_name))
        elif dst_name in FLOAT_COLUMNS:
            arrays.append(_parse_float_column(col, dst_name))
        else:
            arrays.append(col)

    table = pa.Table.from_arrays(arrays, schema=PARQUET_SCHEMA)

    camis_col = table["camis"]
    if camis_col.null_count > 0:
        raise ValidationError(
            f"Found {camis_col.null_count} null values in required column 'camis'"
        )

    distinct_camis = pc.count_distinct(camis_col).as_py()
    if distinct_camis is None or distinct_camis < cfg.min_distinct_camis:
        raise ValidationError(
            f"Distinct camis count {distinct_camis} is below minimum {cfg.min_distinct_camis}"
        )

    record_date_col = table["record_date"]
    if record_date_col.null_count > 0:
        raise ValidationError(
            f"Found {record_date_col.null_count} null values in required column 'record_date'"
        )

    logger.info(
        "Validated %s rows across %s distinct camis", f"{row_count:,}", f"{distinct_camis:,}"
    )
    return table, unexpected_columns


def _count_matching(mask: ArrowColumn) -> int:
    total = pc.sum(mask).as_py()
    return int(total) if total is not None else 0


def build_snapshot(
    csv_path: Path,
    output_dir: Path,
    *,
    csv_sha256: str | None = None,
    csv_bytes: int | None = None,
    fetched_at: str | None = None,
    source_metadata: dict[str, Any] | None = None,
    csv_url: str = CSV_DOWNLOAD_URL,
    metadata_url: str = METADATA_URL,
    validation: ValidationConfig | None = None,
    compression_level: int = 3,
    allow_legacy_schema: bool = False,
) -> SnapshotBuildResult:
    """Validate a DOHMH CSV and write its Zstd Parquet file and metadata.json snapshot.

    Output lands in ``output_dir/snapshots/record_date=<date>/``. When the CSV
    holds several record dates, the latest one names the snapshot. The default
    bounds expect the full dataset, so pass an explicit ``ValidationConfig`` for
    a small CSV.

    Args:
        csv_path: Path to the Socrata CSV export.
        output_dir: Archive root that receives the ``snapshots/`` tree.
        csv_sha256: Precomputed CSV digest. Both ``csv_sha256`` and ``csv_bytes``
            must be given to skip hashing; otherwise both are recomputed from
            ``csv_path``.
        csv_bytes: Precomputed CSV size in bytes.
        fetched_at: UTC fetch timestamp to record. Defaults to now.
        source_metadata: Socrata view metadata to embed in ``metadata.json``.
        csv_url: Source CSV URL to record.
        metadata_url: Source metadata URL to record.
        validation: Row and establishment bounds. Defaults to ``ValidationConfig()``.
        compression_level: Zstd compression level for the Parquet file.
        allow_legacy_schema: Accept older 18- and 26-column exports. See
            ``load_and_validate_csv``.

    Returns:
        A ``SnapshotBuildResult`` describing the written files.

    Raises:
        ValidationError: If the CSV fails validation. See ``load_and_validate_csv``.
    """
    started = time.monotonic()
    if csv_sha256 is None or csv_bytes is None:
        csv_sha256, csv_bytes = sha256_file(csv_path)

    fetched_ts = fetched_at or dt.datetime.now(dt.UTC).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )

    table, unexpected_columns = load_and_validate_csv(
        csv_path, validation=validation, allow_legacy_schema=allow_legacy_schema
    )

    distinct_record_dates = sorted(
        d.isoformat() for d in pc.unique(table["record_date"]).to_pylist() if d is not None
    )
    if not distinct_record_dates:
        raise ValidationError("No non-null record_date values found")
    if len(distinct_record_dates) > 1:
        logger.warning(
            "Multiple record_date values found in snapshot: %s; using max",
            distinct_record_dates,
        )
    record_date = distinct_record_dates[-1]

    snapshot_dir = output_dir / "snapshots" / f"record_date={record_date}"
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = snapshot_dir / "inspections.parquet"
    metadata_path = snapshot_dir / "metadata.json"

    logger.info(
        "Writing Zstd Parquet snapshot (record_date=%s, level=%d) to %s",
        record_date,
        compression_level,
        parquet_path,
    )
    pq.write_table(
        table,
        parquet_path,
        compression="zstd",
        compression_level=compression_level,
        use_dictionary=True,
        write_statistics=True,
    )
    parquet_sha256, parquet_bytes = sha256_file(parquet_path)

    row_count = table.num_rows
    distinct_camis = int(pc.count_distinct(table["camis"]).as_py())

    sentinel_scalar = pa.scalar(UNINSPECTED_SENTINEL_DATE, type=pa.date32())
    sentinel_mask = pc.equal(table["inspection_date"], sentinel_scalar)
    uninspected_sentinel_rows = _count_matching(sentinel_mask)

    non_sentinel_dates = pc.filter(
        table["inspection_date"],
        pc.and_(pc.is_valid(table["inspection_date"]), pc.invert(sentinel_mask)),
    )
    min_insp = pc.min(non_sentinel_dates).as_py() if len(non_sentinel_dates) > 0 else None
    max_insp = pc.max(non_sentinel_dates).as_py() if len(non_sentinel_dates) > 0 else None

    zero_float = pa.scalar(0.0, type=pa.float64())
    zero_coord_mask = pc.and_(
        pc.equal(table["latitude"], zero_float),
        pc.equal(table["longitude"], zero_float),
    )
    zero_coordinate_rows = _count_matching(zero_coord_mask)

    null_counts = {name: int(table[name].null_count) for name in CANONICAL_COLUMNS}

    metadata: dict[str, Any] = {
        "schema_version": 1,
        "dataset_id": DATASET_ID,
        "record_date": record_date,
        "distinct_record_dates": distinct_record_dates,
        "row_count": row_count,
        "distinct_camis": distinct_camis,
        "uninspected_sentinel_rows": uninspected_sentinel_rows,
        "zero_coordinate_rows": zero_coordinate_rows,
        "min_inspection_date": min_insp.isoformat() if min_insp is not None else None,
        "max_inspection_date": max_insp.isoformat() if max_insp is not None else None,
        "parquet": {
            "path": f"snapshots/record_date={record_date}/inspections.parquet",
            "compression": "zstd",
            "compression_level": compression_level,
            "bytes": parquet_bytes,
            "sha256": parquet_sha256,
        },
        "source": {
            "csv_url": csv_url,
            "metadata_url": metadata_url,
            "fetched_at": fetched_ts,
            "csv_bytes": csv_bytes,
            "csv_sha256": csv_sha256,
            "view_metadata": source_metadata or {},
            "unexpected_source_columns": unexpected_columns,
        },
        "columns": [{"name": field.name, "type": str(field.type)} for field in PARQUET_SCHEMA],
        "null_counts": null_counts,
    }

    metadata_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    elapsed = time.monotonic() - started
    logger.info(
        "Built snapshot %s: %.1f MiB Parquet (%s sentinel rows, %s zero-coord rows) in %.1fs",
        record_date,
        parquet_bytes / (1024 * 1024),
        f"{uninspected_sentinel_rows:,}",
        f"{zero_coordinate_rows:,}",
        elapsed,
    )

    return SnapshotBuildResult(
        record_date=record_date,
        parquet_path=parquet_path,
        metadata_path=metadata_path,
        parquet_sha256=parquet_sha256,
        parquet_bytes=parquet_bytes,
        csv_sha256=csv_sha256,
        csv_bytes=csv_bytes,
        row_count=row_count,
        distinct_camis=distinct_camis,
        metadata=metadata,
    )
