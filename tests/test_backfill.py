from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from dohmh_archive.backfill import build_capture_snapshot, load_captures, run_backfill
from dohmh_archive.schema import REQUIRED_CSV_COLUMNS
from dohmh_archive.transform import ValidationConfig, ValidationError, build_snapshot
from tests.test_transform import SAMPLE_ROWS, _write_csv

RELAXED = ValidationConfig(min_rows=1, max_rows=100, min_distinct_camis=1)
LEGACY_COLUMNS = [
    c
    for c in REQUIRED_CSV_COLUMNS
    if c
    not in {
        "Latitude",
        "Longitude",
        "Community Board",
        "Council District",
        "Census Tract",
        "BIN",
        "BBL",
        "NTA",
        "Location",
    }
]
ERROR_TAIL = (
    b"50000001,CUT OFF,Queens,{\n"
    b'  "error" : true,\n  "message" : "Internal error",\n  "status" : 500\n}'
)


def _make_archive(
    tmp_path: Path, *, sha_override: str | None = None, tail: bytes = b"", status: str = "ok"
) -> Path:
    archive = tmp_path / "archive"
    archive.mkdir()
    rows = [{**row, "RECORD DATE": "04/02/2020"} for row in SAMPLE_ROWS]
    csv_path = _write_csv(tmp_path / "raw.csv", rows, fieldnames=LEGACY_COLUMNS)
    raw = csv_path.read_bytes() + tail
    (archive / "cap.csv.gz").write_bytes(gzip.compress(raw))
    manifest = {
        "captures": [
            {
                "timestamp": "20200403010203",
                "original": "https://data.cityofnewyork.us/api/views/43nn-pn8j/rows.csv",
                "wayback_url": "https://web.archive.org/web/20200403010203id_/https://example/x.csv",
                "digest": "ABC",
                "file": "cap.csv.gz",
                "status": status,
                "raw_bytes": len(raw),
                "sha256": sha_override or hashlib.sha256(raw).hexdigest(),
            },
            {"timestamp": "20190101000000", "status": "failed"},
        ]
    }
    path = archive / "wayback_manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def test_legacy_schema_fills_missing_columns_with_nulls(tmp_path: Path) -> None:
    csv_path = _write_csv(tmp_path / "old.csv", SAMPLE_ROWS, fieldnames=LEGACY_COLUMNS)

    with pytest.raises(ValidationError, match="Missing required CSV columns"):
        build_snapshot(csv_path, tmp_path / "strict", validation=RELAXED)

    result = build_snapshot(
        csv_path, tmp_path / "out", validation=RELAXED, allow_legacy_schema=True
    )
    row = pq.read_table(result.parquet_path).to_pylist()[0]
    assert row["camis"] == "50173113"
    assert row["latitude"] is None
    assert row["location"] is None


def test_legacy_mode_drops_truncated_trailing_rows(tmp_path: Path) -> None:
    csv_path = _write_csv(tmp_path / "cut.csv", SAMPLE_ROWS)
    with csv_path.open("a", encoding="utf-8") as fh:
        fh.write('50000001,CUT OFF,Queens\n{\n  "error" : true\n}\n')

    with pytest.raises(ValidationError, match="Failed to parse CSV"):
        build_snapshot(csv_path, tmp_path / "out", validation=RELAXED, allow_legacy_schema=True)


def test_unexpected_missing_column_is_rejected_in_legacy_mode(tmp_path: Path) -> None:
    cols = [c for c in LEGACY_COLUMNS if c != "VIOLATION CODE"]
    csv_path = _write_csv(tmp_path / "bad.csv", SAMPLE_ROWS, fieldnames=cols)

    with pytest.raises(ValidationError, match="Missing required CSV columns"):
        build_snapshot(csv_path, tmp_path / "out", validation=RELAXED, allow_legacy_schema=True)


def test_socrata_error_tail_is_stripped_from_capture(tmp_path: Path) -> None:
    manifest = _make_archive(tmp_path, tail=ERROR_TAIL)
    (capture,) = load_captures(manifest)

    result = build_capture_snapshot(
        capture, archive_dir=manifest.parent, output_dir=tmp_path / "out", validation=RELAXED
    )
    assert result.row_count == 2


def test_run_backfill_reports_unpublishable_conflict_as_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dohmh_archive import backfill
    from dohmh_archive.manifest import PublishDecision
    from dohmh_archive.publish import PublishResult

    def fake_publish(**kwargs: object) -> PublishResult:
        decision = PublishDecision(
            should_publish=False, reason="different hash", update_latest=False
        )
        return PublishResult(published=False, decision=decision, manifest={}, head_sha=None)

    monkeypatch.setattr(backfill, "publish_to_huggingface", fake_publish)
    manifest = _make_archive(tmp_path)

    items = list(
        run_backfill(manifest, work_dir=tmp_path / "work", hf_repo_id="x/y", validation=RELAXED)
    )
    assert items[0].failed is True


def test_run_backfill_continues_after_publish_io_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dohmh_archive import backfill

    def fake_publish(**kwargs: object) -> None:
        raise OSError("hub unreachable")

    monkeypatch.setattr(backfill, "publish_to_huggingface", fake_publish)
    manifest = _make_archive(tmp_path)

    items = list(
        run_backfill(manifest, work_dir=tmp_path / "work", hf_repo_id="x/y", validation=RELAXED)
    )
    assert items[0].failed is True
    assert "hub unreachable" in items[0].reason


def test_other_error_tails_are_not_stripped(tmp_path: Path) -> None:
    tail = ERROR_TAIL.replace(b"Internal error", b"Forbidden").replace(b"500", b"403")
    manifest = _make_archive(tmp_path, tail=tail)
    (capture,) = load_captures(manifest)

    with pytest.raises(ValidationError):
        build_capture_snapshot(
            capture, archive_dir=manifest.parent, output_dir=tmp_path / "out", validation=RELAXED
        )


def test_run_backfill_reports_corrupt_gzip_and_keeps_output(tmp_path: Path) -> None:
    manifest = _make_archive(tmp_path)
    gz_path = manifest.parent / "cap.csv.gz"
    gz_path.write_bytes(gz_path.read_bytes()[:-20])
    kept = tmp_path / "work" / "20200403010203" / "inspections.parquet"
    kept.parent.mkdir(parents=True)
    kept.write_bytes(b"previous")

    items = list(run_backfill(manifest, work_dir=tmp_path / "work", validation=RELAXED))
    assert items[0].failed is True
    assert kept.read_bytes() == b"previous"


def test_legacy_location_alias_maps_to_location(tmp_path: Path) -> None:
    cols = [("Location Point" if c == "Location" else c) for c in REQUIRED_CSV_COLUMNS]
    rows = [{**row, "Location Point": row["Location"]} for row in SAMPLE_ROWS]
    csv_path = _write_csv(tmp_path / "alias.csv", rows, fieldnames=cols)

    result = build_snapshot(
        csv_path, tmp_path / "out", validation=RELAXED, allow_legacy_schema=True
    )
    first = pq.read_table(result.parquet_path).to_pylist()[0]
    assert first["location"] == SAMPLE_ROWS[0]["Location"]


def test_capture_snapshot_records_wayback_provenance(tmp_path: Path) -> None:
    manifest = _make_archive(tmp_path)
    (capture,) = load_captures(manifest)

    result = build_capture_snapshot(
        capture, archive_dir=manifest.parent, output_dir=tmp_path / "out", validation=RELAXED
    )
    meta = json.loads(result.metadata_path.read_text(encoding="utf-8"))
    assert meta["source"]["csv_url"].startswith("https://web.archive.org/")
    assert meta["source"]["csv_sha256"] == capture.sha256


def test_checksum_mismatch_is_rejected(tmp_path: Path) -> None:
    manifest = _make_archive(tmp_path, sha_override="0" * 64)
    (capture,) = load_captures(manifest)

    with pytest.raises(ValueError, match="does not match"):
        build_capture_snapshot(
            capture, archive_dir=manifest.parent, output_dir=tmp_path / "out", validation=RELAXED
        )


def test_run_backfill_without_repo_builds_only(tmp_path: Path) -> None:
    manifest = _make_archive(tmp_path)

    items = list(run_backfill(manifest, work_dir=tmp_path / "work", validation=RELAXED))
    assert len(items) == 1
    assert items[0].published is False
