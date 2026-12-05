"""One-time backfill of archived Wayback Machine captures into the snapshot archive."""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import json
import logging
import re
import shutil
import tempfile
import zlib
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote

from dohmh_archive.publish import PublishResult, publish_to_huggingface
from dohmh_archive.transform import (
    SnapshotBuildResult,
    ValidationConfig,
    ValidationError,
    build_snapshot,
)

logger = logging.getLogger(__name__)

_ERROR_TAIL = re.compile(
    rb'\{\s*"error"\s*:\s*true,\s*"message"\s*:\s*"Internal error",\s*"status"\s*:\s*500\s*\}\s*$'
)

CDX_URL = "https://web.archive.org/cdx/search/cdx"
_CHUNK = 1 << 20


@dataclass(frozen=True)
class WaybackCapture:
    """One successfully archived Wayback Machine capture listed in wayback_manifest.json."""

    timestamp: str
    original_url: str
    wayback_url: str
    digest: str
    sha256: str
    raw_bytes: int
    file: str

    @property
    def captured_at(self) -> str:
        """The capture time as a UTC ISO 8601 string.

        Returns:
            The Wayback timestamp formatted like ``2020-04-03T01:02:03Z``.

        Examples:
            >>> cap = WaybackCapture("20200403010203", "u", "w", "d", "s", 1, "f.gz")
            >>> cap.captured_at
            '2020-04-03T01:02:03Z'
        """
        parsed = dt.datetime.strptime(self.timestamp, "%Y%m%d%H%M%S")
        return parsed.replace(tzinfo=dt.UTC).isoformat().replace("+00:00", "Z")

    @property
    def cdx_url(self) -> str:
        """The CDX API query that lists this capture.

        Returns:
            A Wayback CDX URL restricted to the capture's original URL and timestamp.

        Examples:
            >>> cap = WaybackCapture("20200403010203", "https://a/b", "w", "d", "s", 1, "f.gz")
            >>> cap.cdx_url.endswith("&from=20200403010203&to=20200403010203&output=json")
            True
        """
        return (
            f"{CDX_URL}?url={quote(self.original_url, safe='')}"
            f"&from={self.timestamp}&to={self.timestamp}&output=json"
        )


@dataclass(frozen=True)
class BackfillItem:
    """Outcome of backfilling a single capture."""

    capture: WaybackCapture
    record_date: str
    published: bool
    reason: str
    commit_url: str | None
    failed: bool = False


def load_captures(manifest_path: Path) -> list[WaybackCapture]:
    """Return the ``ok`` captures from wayback_manifest.json, oldest first.

    Args:
        manifest_path: Path to ``wayback_manifest.json``.

    Returns:
        The captures whose ``status`` is ``ok``, sorted by Wayback timestamp.

    Raises:
        FileNotFoundError: If ``manifest_path`` does not exist.
        KeyError: If an ``ok`` entry lacks a required field.
        json.JSONDecodeError: If the manifest is not valid JSON.
    """
    raw: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
    captures = [
        WaybackCapture(
            timestamp=str(entry["timestamp"]),
            original_url=str(entry["original"]),
            wayback_url=str(entry["wayback_url"]),
            digest=str(entry["digest"]),
            sha256=str(entry["sha256"]),
            raw_bytes=int(entry["raw_bytes"]),
            file=str(entry["file"]),
        )
        for entry in raw.get("captures", [])
        if entry.get("status") == "ok"
    ]
    return sorted(captures, key=lambda c: c.timestamp)


def _gunzip_verified(src: Path, dest: Path, capture: WaybackCapture) -> None:
    """Decompress ``src`` to ``dest`` and require its SHA-256 and size to match the manifest."""
    hasher = hashlib.sha256()
    total = 0
    with gzip.open(src, "rb") as fin, dest.open("wb") as fout:
        for chunk in iter(lambda: fin.read(_CHUNK), b""):
            hasher.update(chunk)
            total += len(chunk)
            fout.write(chunk)
    if hasher.hexdigest() != capture.sha256 or total != capture.raw_bytes:
        raise ValueError(
            f"{src.name}: decompressed CSV does not match wayback_manifest.json "
            f"(sha256={hasher.hexdigest()}, bytes={total})"
        )


def _strip_socrata_error_tail(csv_path: Path) -> bool:
    """Cut a trailing Socrata ``500`` JSON error body, and the row it interrupted, off a CSV.

    Some captures were truncated when Socrata failed mid-export and appended its error body.
    Only that exact tail is removed; any other malformed row still fails parsing.
    """
    window = 8192
    size = csv_path.stat().st_size
    start = max(0, size - window)
    with csv_path.open("rb") as fh:
        fh.seek(start)
        tail = fh.read()
    match = _ERROR_TAIL.search(tail)
    if match is None:
        return False
    line_start = tail.rfind(b"\n", 0, match.start())
    if line_start < 0:
        raise ValueError(f"{csv_path.name}: could not locate the row interrupted by the error body")
    with csv_path.open("r+b") as fh:
        fh.truncate(start + line_start + 1)
    return True


def build_capture_snapshot(
    capture: WaybackCapture,
    *,
    archive_dir: Path,
    output_dir: Path,
    validation: ValidationConfig | None = None,
    compression_level: int = 3,
) -> SnapshotBuildResult:
    """Verify, decompress, and convert one Wayback capture into a staged snapshot.

    A trailing Socrata ``500`` error body, and the row it interrupted, are stripped
    after the checksum check. Other malformed rows still fail.

    Args:
        capture: Capture to convert.
        archive_dir: Directory holding the capture's ``.csv.gz`` file.
        output_dir: Archive root that receives the ``snapshots/`` tree.
        validation: Row and establishment bounds. Defaults to ``ValidationConfig()``.
        compression_level: Zstd compression level for the Parquet file.

    Returns:
        A ``SnapshotBuildResult`` whose metadata records the Wayback URL, timestamp,
        and digest as the source.

    Raises:
        FileNotFoundError: If the capture file is missing.
        ValueError: If the decompressed CSV does not match the manifest checksum or size.
        ValidationError: If the CSV fails validation.
        EOFError: If the gzip file is truncated.
    """
    gz_path = archive_dir / capture.file
    if not gz_path.exists():
        raise FileNotFoundError(f"Missing Wayback capture file: {gz_path}")

    with tempfile.TemporaryDirectory(prefix="dohmh-wayback-") as tmp:
        csv_path = Path(tmp) / "source.csv"
        _gunzip_verified(gz_path, csv_path, capture)
        if _strip_socrata_error_tail(csv_path):
            logger.warning(
                "Capture %s ends in a Socrata error body; dropped it and the interrupted row",
                capture.timestamp,
            )
        return build_snapshot(
            csv_path,
            output_dir,
            csv_sha256=capture.sha256,
            csv_bytes=capture.raw_bytes,
            fetched_at=capture.captured_at,
            csv_url=capture.wayback_url,
            metadata_url=capture.cdx_url,
            source_metadata={
                "origin": "wayback_machine",
                "wayback_timestamp": capture.timestamp,
                "wayback_digest": capture.digest,
                "original_url": capture.original_url,
            },
            validation=validation,
            compression_level=compression_level,
            allow_legacy_schema=True,
        )


def run_backfill(
    manifest_path: Path,
    *,
    archive_dir: Path | None = None,
    work_dir: Path | None = None,
    hf_repo_id: str | None = None,
    hf_token: str | None = None,
    dry_run: bool = False,
    force: bool = False,
    only: set[str] | None = None,
    validation: ValidationConfig | None = None,
    compression_level: int = 3,
) -> Iterator[BackfillItem]:
    """Convert and publish each Wayback capture, yielding one result per capture.

    Without ``hf_repo_id`` snapshots are only built under ``work_dir``. Publishing never
    advances ``latest/inspections.parquet``. A capture that fails to build or publish
    yields an item with ``failed=True`` and the run continues.

    Args:
        manifest_path: Path to ``wayback_manifest.json``.
        archive_dir: Directory holding the capture files. Defaults to the manifest's directory.
        work_dir: Directory for staged snapshots. Defaults to a temporary directory
            that is removed afterwards; a given directory is kept.
        hf_repo_id: Dataset repo ID to publish to, such as ``user/dataset``.
        hf_token: Hub token. When unset, ``huggingface_hub`` resolves credentials.
        dry_run: Evaluate each publish decision without committing.
        force: Replace an archived record date that has a different hash.
        only: Restrict to captures whose ``YYYYMMDD`` date or full timestamp is listed.
        validation: Row and establishment bounds. Defaults to ``ValidationConfig()``.
        compression_level: Zstd compression level for the Parquet files.

    Yields:
        A ``BackfillItem`` per capture, in timestamp order.
    """
    source_dir = archive_dir or manifest_path.parent
    captures = load_captures(manifest_path)
    if bool(only):
        captures = [c for c in captures if c.timestamp[:8] in only or c.timestamp in only]

    owns_work_dir = work_dir is None
    base = Path(tempfile.mkdtemp(prefix="dohmh-backfill-")) if work_dir is None else work_dir
    base.mkdir(parents=True, exist_ok=True)
    try:
        for capture in captures:
            stage = base / capture.timestamp
            try:
                snapshot = build_capture_snapshot(
                    capture,
                    archive_dir=source_dir,
                    output_dir=stage,
                    validation=validation,
                    compression_level=compression_level,
                )
            except (ValidationError, ValueError, OSError, EOFError, zlib.error) as exc:
                logger.error("Skipping capture %s: %s", capture.timestamp, exc)
                yield BackfillItem(
                    capture=capture,
                    record_date="",
                    published=False,
                    reason=f"skipped: {str(exc)[:200]}",
                    commit_url=None,
                    failed=True,
                )
                if owns_work_dir:
                    shutil.rmtree(stage, ignore_errors=True)
                continue
            result: PublishResult | None = None
            failed = False
            reason = "built locally (no --hf-repo-id)"
            if bool(hf_repo_id):
                try:
                    result = publish_to_huggingface(
                        snapshot=snapshot,
                        repo_id=hf_repo_id,
                        token=hf_token,
                        force=force,
                        dry_run=dry_run,
                        allow_update_latest=False,
                    )
                except (ValueError, OSError) as exc:
                    # Hub HTTP and connection errors derive from OSError.
                    logger.error("Publish failed for capture %s: %s", capture.timestamp, exc)
                    reason = f"publish failed: {str(exc)[:200]}"
                    failed = True
                else:
                    decision = result.decision
                    reason = decision.reason
                    # A different hash for an archived date is a conflict; same hash is a rerun.
                    failed = not decision.should_publish and not decision.already_archived_identical
            yield BackfillItem(
                capture=capture,
                record_date=snapshot.record_date,
                published=bool(result and result.published),
                reason=reason,
                commit_url=result.commit_url if result else None,
                failed=failed,
            )
            if owns_work_dir:
                shutil.rmtree(stage, ignore_errors=True)
    finally:
        if owns_work_dir:
            shutil.rmtree(base, ignore_errors=True)
