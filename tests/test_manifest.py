"""Tests for manifest.json deduplication and change detection."""

from __future__ import annotations

from pathlib import Path

from dohmh_archive.manifest import empty_manifest, evaluate_publish_decision, update_manifest
from dohmh_archive.transform import SnapshotBuildResult


def _fake_snapshot(record_date: str, csv_sha256: str) -> SnapshotBuildResult:
    return SnapshotBuildResult(
        record_date=record_date,
        parquet_path=Path(f"snapshots/record_date={record_date}/inspections.parquet"),
        metadata_path=Path(f"snapshots/record_date={record_date}/metadata.json"),
        parquet_sha256=f"pq-{record_date}",
        parquet_bytes=1024,
        csv_sha256=csv_sha256,
        csv_bytes=4096,
        row_count=294754,
        distinct_camis=31526,
        metadata={
            "source": {
                "fetched_at": "2026-12-04T14:00:00Z",
                "view_metadata": {"rowsUpdatedAt": 1796425985},
            }
        },
    )


def test_first_snapshot_publishes_and_updates_latest() -> None:
    manifest = empty_manifest()
    decision = evaluate_publish_decision(manifest, record_date="2026-12-04", csv_sha256="hash-1")
    assert decision.should_publish is True
    assert decision.update_latest is True


def test_same_record_date_is_skipped_unless_forced() -> None:
    manifest = update_manifest(empty_manifest(), _fake_snapshot("2026-12-04", "hash-1"))

    same_hash = evaluate_publish_decision(manifest, record_date="2026-12-04", csv_sha256="hash-1")
    assert same_hash.should_publish is False

    diff_hash = evaluate_publish_decision(manifest, record_date="2026-12-04", csv_sha256="hash-2")
    assert diff_hash.should_publish is False
    assert "--force" in diff_hash.reason

    forced = evaluate_publish_decision(
        manifest, record_date="2026-12-04", csv_sha256="hash-2", force=True
    )
    assert forced.should_publish is True
    assert forced.update_latest is True


def test_unchanged_csv_hash_skips_new_record_date() -> None:
    manifest = update_manifest(empty_manifest(), _fake_snapshot("2026-12-04", "hash-1"))

    unchanged = evaluate_publish_decision(manifest, record_date="2026-12-05", csv_sha256="hash-1")
    assert unchanged.should_publish is False
    assert "unchanged" in unchanged.reason


def test_backfill_older_record_date_keeps_latest_pointing_to_newest() -> None:
    manifest = update_manifest(empty_manifest(), _fake_snapshot("2026-12-04", "hash-2"))

    decision = evaluate_publish_decision(manifest, record_date="2026-12-01", csv_sha256="hash-1")
    assert decision.should_publish is True
    assert decision.update_latest is False

    updated = update_manifest(manifest, _fake_snapshot("2026-12-01", "hash-1"))
    assert updated["latest_record_date"] == "2026-12-04"
    assert [s["record_date"] for s in updated["snapshots"]] == ["2026-12-01", "2026-12-04"]
