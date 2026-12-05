"""Manage manifest.json snapshot index and change detection."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dohmh_archive.schema import DATASET_ID
from dohmh_archive.transform import SnapshotBuildResult

MANIFEST_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class PublishDecision:
    """Outcome of checking a candidate snapshot against the current manifest.

    Attributes:
        should_publish: Whether the snapshot should be published.
        reason: Human-readable explanation of the decision.
        update_latest: Whether ``latest/`` should advance to this snapshot.
        already_archived_identical: True when the same record date and CSV hash
            are already archived.
    """

    should_publish: bool
    reason: str
    update_latest: bool
    already_archived_identical: bool = False


def empty_manifest() -> dict[str, Any]:
    """Return an empty manifest dictionary for the configured dataset.

    Returns:
        A manifest with no snapshots and ``None`` for ``latest_record_date``
        and ``updated_at``.

    Examples:
        >>> from dohmh_archive.manifest import empty_manifest
        >>> manifest = empty_manifest()
        >>> manifest["dataset_id"], manifest["snapshots"]
        ('43nn-pn8j', [])
    """
    return {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "dataset_id": DATASET_ID,
        "latest_record_date": None,
        "updated_at": None,
        "snapshots": [],
    }


def load_manifest(path: Path) -> dict[str, Any]:
    """Load a manifest JSON file from disk, or return an empty manifest if absent.

    Args:
        path: Location of ``manifest.json``.

    Returns:
        The parsed manifest, or ``empty_manifest()`` when ``path`` does not exist.

    Raises:
        json.JSONDecodeError: If the file exists but is not valid JSON.

    Examples:
        >>> import tempfile
        >>> from pathlib import Path
        >>> from dohmh_archive.manifest import load_manifest
        >>> with tempfile.TemporaryDirectory() as tmp:
        ...     load_manifest(Path(tmp) / "manifest.json")["snapshots"]
        []
    """
    if not path.exists():
        return empty_manifest()
    return json.loads(path.read_text(encoding="utf-8"))


def save_manifest(manifest: dict[str, Any], path: Path) -> None:
    """Write a manifest dictionary to disk as formatted JSON.

    The write goes through a ``.part`` file and a rename, so readers never see a
    partially written manifest.

    Args:
        manifest: Manifest dictionary to serialize.
        path: Destination file. Parent directories are created.

    Raises:
        TypeError: If the manifest contains values that are not JSON serializable.
        OSError: If the file cannot be written.

    Examples:
        >>> import tempfile
        >>> from pathlib import Path
        >>> from dohmh_archive.manifest import empty_manifest, load_manifest, save_manifest
        >>> with tempfile.TemporaryDirectory() as tmp:
        ...     path = Path(tmp) / "manifest.json"
        ...     save_manifest(empty_manifest(), path)
        ...     load_manifest(path) == empty_manifest()
        True
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".part")
    try:
        tmp_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        tmp_path.replace(path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def evaluate_publish_decision(
    manifest: dict[str, Any],
    *,
    record_date: str,
    csv_sha256: str,
    force: bool = False,
) -> PublishDecision:
    """Decide whether a snapshot should be published and whether ``latest/`` should advance.

    Args:
        manifest: Current manifest, such as from ``load_manifest``.
        record_date: ``YYYY-MM-DD`` record date of the candidate snapshot.
        csv_sha256: SHA-256 digest of the candidate's source CSV.
        force: Publish even when the record date is already archived or the CSV
            is unchanged.

    Returns:
        A ``PublishDecision``. Publishing is declined when the record date is
        already archived, or when the CSV hash matches the latest snapshot.

    Examples:
        >>> from dohmh_archive.manifest import empty_manifest, evaluate_publish_decision
        >>> decision = evaluate_publish_decision(
        ...     empty_manifest(), record_date="2026-01-05", csv_sha256="abc"
        ... )
        >>> decision.should_publish, decision.update_latest
        (True, True)
        >>> decision.reason
        'new snapshot for record_date 2026-01-05'
    """
    snapshots: list[dict[str, Any]] = manifest.get("snapshots", [])
    latest_entry = snapshots[-1] if snapshots else None
    latest_record_date = manifest.get("latest_record_date") or (
        latest_entry["record_date"] if latest_entry is not None else None
    )

    update_latest = latest_record_date is None or record_date >= latest_record_date

    if force:
        return PublishDecision(
            should_publish=True,
            reason="forced",
            update_latest=update_latest,
        )

    existing_same_date = next(
        (entry for entry in snapshots if entry.get("record_date") == record_date),
        None,
    )
    if existing_same_date is not None:
        if existing_same_date.get("csv_sha256") == csv_sha256:
            return PublishDecision(
                should_publish=False,
                reason=f"record_date {record_date} already archived with identical CSV hash",
                update_latest=False,
                already_archived_identical=True,
            )
        return PublishDecision(
            should_publish=False,
            reason=(
                f"record_date {record_date} already archived with a different CSV hash; "
                "pass --force to overwrite an existing dated snapshot"
            ),
            update_latest=False,
        )

    if latest_entry is not None and latest_entry.get("csv_sha256") == csv_sha256:
        return PublishDecision(
            should_publish=False,
            reason=(
                f"CSV content unchanged since latest snapshot {latest_entry.get('record_date')}"
            ),
            update_latest=False,
        )

    return PublishDecision(
        should_publish=True,
        reason=f"new snapshot for record_date {record_date}",
        update_latest=update_latest,
    )


def source_unchanged_reason(
    manifest: dict[str, Any],
    *,
    rows_updated_at: int | None,
    row_count: int | None,
) -> str | None:
    """Explain why the live source matches the latest archived snapshot, or return None.

    Both ``rowsUpdatedAt`` and the row count must equal the latest snapshot's
    ``source_rows_updated_at`` and ``row_count``. Snapshots without a recorded
    ``source_rows_updated_at`` (such as Wayback backfills) never match.

    Args:
        manifest: Current manifest, such as from ``load_manifest``.
        rows_updated_at: ``rowsUpdatedAt`` from the live Socrata view metadata.
        row_count: Live row count from a SODA ``count(*)`` query.

    Returns:
        A human-readable reason when the source is unchanged, otherwise ``None``.

    Examples:
        >>> from dohmh_archive.manifest import source_unchanged_reason
        >>> manifest = {
        ...     "snapshots": [
        ...         {"record_date": "2026-01-05", "source_rows_updated_at": 10, "row_count": 3}
        ...     ]
        ... }
        >>> source_unchanged_reason(manifest, rows_updated_at=10, row_count=3)
        'source unchanged since latest snapshot 2026-01-05 (rowsUpdatedAt=10, rows=3)'
        >>> source_unchanged_reason(manifest, rows_updated_at=11, row_count=3) is None
        True
    """
    snapshots: list[dict[str, Any]] = manifest.get("snapshots", [])
    if not snapshots or rows_updated_at is None or row_count is None:
        return None
    latest = snapshots[-1]
    if (
        latest.get("source_rows_updated_at") == rows_updated_at
        and latest.get("row_count") == row_count
    ):
        return (
            f"source unchanged since latest snapshot {latest.get('record_date')} "
            f"(rowsUpdatedAt={rows_updated_at}, rows={row_count})"
        )
    return None


def update_manifest(
    manifest: dict[str, Any],
    snapshot: SnapshotBuildResult,
    *,
    published_at: str | None = None,
) -> dict[str, Any]:
    """Return a copy of the manifest with the snapshot entry inserted or replaced in date order.

    Args:
        manifest: Current manifest. It is not modified.
        snapshot: Built snapshot to record.
        published_at: UTC timestamp to record. Defaults to the current time.

    Returns:
        A new manifest whose snapshots are sorted by record date, with
        ``latest_record_date`` and ``updated_at`` refreshed.
    """
    now_iso = published_at or dt.datetime.now(dt.UTC).replace(microsecond=0).isoformat().replace(
        "+00:00", "Z"
    )
    source_meta = snapshot.metadata.get("source", {})
    view_meta = source_meta.get("view_metadata", {})

    new_entry: dict[str, Any] = {
        "record_date": snapshot.record_date,
        "parquet_path": f"snapshots/record_date={snapshot.record_date}/inspections.parquet",
        "metadata_path": f"snapshots/record_date={snapshot.record_date}/metadata.json",
        "row_count": snapshot.row_count,
        "distinct_camis": snapshot.distinct_camis,
        "parquet_bytes": snapshot.parquet_bytes,
        "parquet_sha256": snapshot.parquet_sha256,
        "csv_bytes": snapshot.csv_bytes,
        "csv_sha256": snapshot.csv_sha256,
        "source_rows_updated_at": view_meta.get("rowsUpdatedAt"),
        "fetched_at": source_meta.get("fetched_at"),
        "published_at": now_iso,
    }

    existing = [
        entry
        for entry in manifest.get("snapshots", [])
        if entry.get("record_date") != snapshot.record_date
    ]
    existing.append(new_entry)
    existing.sort(key=lambda item: item["record_date"])

    return {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "dataset_id": DATASET_ID,
        "latest_record_date": existing[-1]["record_date"],
        "updated_at": now_iso,
        "snapshots": existing,
    }
