"""End-to-end CLI tests using local CSV fixtures."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dohmh_archive.cli import main
from tests.test_transform import SAMPLE_ROWS, _write_csv


def test_cli_snapshot_and_inspect(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    csv_path = _write_csv(tmp_path / "source.csv", SAMPLE_ROWS)
    out_dir = tmp_path / "out"

    rc = main(
        [
            "snapshot",
            "--csv",
            str(csv_path),
            "--output-dir",
            str(out_dir),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--json",
        ]
    )
    assert rc == 0
    snap_out = json.loads(capsys.readouterr().out)
    assert snap_out["record_date"] == "2026-12-04"
    assert snap_out["row_count"] == 2
    assert snap_out["manifest_updated"] is True
    assert (out_dir / "latest" / "inspections.parquet").exists()
    assert (out_dir / "manifest.json").exists()
    assert (out_dir / "README.md").exists()

    rc_inspect = main(
        [
            "inspect",
            str(out_dir / "snapshots" / "record_date=2026-12-04"),
            "--json",
        ]
    )
    assert rc_inspect == 0
    inspect_out = json.loads(capsys.readouterr().out)
    assert inspect_out["record_date"] == "2026-12-04"
    assert inspect_out["uninspected_sentinel_rows"] == 1
    assert inspect_out["zero_coordinate_rows"] == 1


def test_cli_run_dry_run_with_local_csv(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    csv_path = _write_csv(tmp_path / "source.csv", SAMPLE_ROWS)
    out_dir = tmp_path / "out"

    rc = main(
        [
            "run",
            "--csv",
            str(csv_path),
            "--output-dir",
            str(out_dir),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--source-coop-s3-uri",
            "s3://example-bucket/dohmh",
            "--dry-run",
            "--json",
        ]
    )
    assert rc == 0
    run_out = json.loads(capsys.readouterr().out)
    assert run_out["dry_run"] is True
    assert run_out["hf_published"] is False
    assert run_out["should_publish"] is True
    assert len(run_out["source_coop_mirrored_keys"]) == 5


def test_cli_run_requires_hf_repo_without_dry_run(tmp_path: Path) -> None:
    csv_path = _write_csv(tmp_path / "source.csv", SAMPLE_ROWS)
    rc = main(
        [
            "run",
            "--csv",
            str(csv_path),
            "--output-dir",
            str(tmp_path / "out"),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
        ]
    )
    assert rc == 1


def test_cli_progress_logging_writes_to_stderr_and_respects_quiet(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    csv_path = _write_csv(tmp_path / "source.csv", SAMPLE_ROWS)

    rc = main(
        [
            "snapshot",
            "--csv",
            str(csv_path),
            "--output-dir",
            str(tmp_path / "out-normal"),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--json",
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out)["record_date"] == "2026-12-04"
    assert "Reading and validating CSV" in captured.err
    assert "Built snapshot 2026-12-04" in captured.err

    rc_quiet = main(
        [
            "--quiet",
            "snapshot",
            "--csv",
            str(csv_path),
            "--output-dir",
            str(tmp_path / "out-quiet"),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--json",
        ]
    )
    assert rc_quiet == 0
    quiet_captured = capsys.readouterr()
    assert json.loads(quiet_captured.out)["record_date"] == "2026-12-04"
    assert quiet_captured.err == ""


def test_cli_snapshot_preserves_existing_files_when_skipped(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    csv_a = _write_csv(tmp_path / "a.csv", SAMPLE_ROWS)
    modified_rows = [{**SAMPLE_ROWS[0], "DBA": "CHANGED NAME"}, SAMPLE_ROWS[1]]
    csv_b = _write_csv(tmp_path / "b.csv", modified_rows)
    out_dir = tmp_path / "out"

    rc1 = main(
        [
            "snapshot",
            "--csv",
            str(csv_a),
            "--output-dir",
            str(out_dir),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--json",
        ]
    )
    assert rc1 == 0
    first_out = json.loads(capsys.readouterr().out)
    assert first_out["manifest_updated"] is True

    snap_dir = out_dir / "snapshots" / "record_date=2026-12-04"
    original_parquet_bytes = (snap_dir / "inspections.parquet").read_bytes()
    original_metadata_text = (snap_dir / "metadata.json").read_text(encoding="utf-8")

    rc2 = main(
        [
            "snapshot",
            "--csv",
            str(csv_b),
            "--output-dir",
            str(out_dir),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--json",
        ]
    )
    assert rc2 == 0
    second_out = json.loads(capsys.readouterr().out)
    assert second_out["manifest_updated"] is False
    assert (snap_dir / "inspections.parquet").read_bytes() == original_parquet_bytes
    assert (snap_dir / "metadata.json").read_text(encoding="utf-8") == original_metadata_text

    rc3 = main(
        [
            "snapshot",
            "--csv",
            str(csv_b),
            "--output-dir",
            str(out_dir),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--force",
            "--json",
        ]
    )
    assert rc3 == 0
    third_out = json.loads(capsys.readouterr().out)
    assert third_out["manifest_updated"] is True
    assert (snap_dir / "inspections.parquet").read_bytes() != original_parquet_bytes


def test_cli_run_repairs_s3_mirror_when_hf_already_archived_identical(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from dohmh_archive import cli
    from dohmh_archive.manifest import PublishDecision, empty_manifest, update_manifest
    from dohmh_archive.publish import PublishResult

    csv_path = _write_csv(tmp_path / "source.csv", SAMPLE_ROWS)
    out_dir = tmp_path / "out"
    mirror_calls: list[dict[str, object]] = []

    def _fake_publish_hf(**kwargs: object) -> PublishResult:
        snap = kwargs["snapshot"]
        assert isinstance(snap, cli.SnapshotBuildResult)
        manifest = update_manifest(empty_manifest(), snap)
        return PublishResult(
            published=False,
            decision=PublishDecision(
                should_publish=False,
                reason="already archived with identical CSV hash",
                update_latest=False,
                already_archived_identical=True,
            ),
            manifest=manifest,
        )

    def _fake_mirror(**kwargs: object) -> tuple[str, ...]:
        mirror_calls.append(dict(kwargs))
        return ("dohmh/snapshots/record_date=2026-12-04/inspections.parquet", "dohmh/manifest.json")

    monkeypatch.setattr(cli, "publish_to_huggingface", _fake_publish_hf)
    monkeypatch.setattr(cli, "mirror_to_source_coop", _fake_mirror)

    rc = main(
        [
            "run",
            "--csv",
            str(csv_path),
            "--output-dir",
            str(out_dir),
            "--min-rows",
            "1",
            "--max-rows",
            "100",
            "--min-distinct-camis",
            "1",
            "--hf-repo-id",
            "lowlydba/nyc-dohmh-restaurant-inspections",
            "--source-coop-s3-uri",
            "s3://example-bucket/dohmh",
            "--json",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["hf_published"] is False
    assert len(mirror_calls) == 1
    assert mirror_calls[0]["update_latest"] is True
    assert len(out["source_coop_mirrored_keys"]) == 2
