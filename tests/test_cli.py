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
