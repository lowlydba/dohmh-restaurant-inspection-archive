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


def test_cli_run_skips_download_when_source_unchanged(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from dohmh_archive import cli

    out_dir = tmp_path / "out"
    out_dir.mkdir()
    (out_dir / "manifest.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "dataset_id": "43nn-pn8j",
                "latest_record_date": "2026-12-04",
                "snapshots": [
                    {"record_date": "2026-12-04", "source_rows_updated_at": 100, "row_count": 5}
                ],
            }
        ),
        encoding="utf-8",
    )
    live = {"rows": 5}
    monkeypatch.setattr(cli, "fetch_source_metadata", lambda url: {"rowsUpdatedAt": 100})
    monkeypatch.setattr(cli, "fetch_source_row_count", lambda url: live["rows"])

    def _no_download(*args: object, **kwargs: object) -> None:
        raise AssertionError("CSV should not be downloaded")

    monkeypatch.setattr(cli, "fetch_snapshot", _no_download)

    argv = ["run", "--output-dir", str(out_dir), "--dry-run", "--skip-if-unchanged", "--json"]
    assert main(argv) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["should_publish"] is False
    assert "source unchanged" in summary["decision_reason"]

    live["rows"] = 6
    monkeypatch.setattr(cli, "fetch_snapshot", lambda *a, **k: (_ for _ in ()).throw(KeyError()))
    with pytest.raises(KeyError):
        main(argv)


@pytest.mark.parametrize("extra", [[], ["--source-coop-s3-uri", "s3://example-bucket/dohmh"]])
def test_cli_run_downloads_when_check_cannot_skip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extra: list[str]
) -> None:
    from dohmh_archive import cli

    out_dir = tmp_path / "out"
    out_dir.mkdir()
    (out_dir / "manifest.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "dataset_id": "43nn-pn8j",
                "latest_record_date": "2026-12-04",
                "snapshots": [
                    {"record_date": "2026-12-04", "source_rows_updated_at": 100, "row_count": 5}
                ],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(cli, "fetch_source_metadata", lambda url: {"rowsUpdatedAt": 100})

    def _count(url: str) -> int:
        if not extra:
            raise RuntimeError("503")
        return 5

    monkeypatch.setattr(cli, "fetch_source_row_count", _count)
    monkeypatch.setattr(cli, "fetch_snapshot", lambda *a, **k: (_ for _ in ()).throw(KeyError()))

    argv = ["run", "--output-dir", str(out_dir), "--dry-run", "--skip-if-unchanged", *extra]
    with pytest.raises(KeyError):
        main(argv)


def test_cli_run_skip_check_requires_hf_repo_without_dry_run(tmp_path: Path) -> None:
    assert main(["run", "--output-dir", str(tmp_path), "--skip-if-unchanged"]) == 1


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
    assert second_out["parquet_sha256"] == first_out["parquet_sha256"]
    assert second_out["parquet_bytes"] == first_out["parquet_bytes"]
    assert (snap_dir / "inspections.parquet").read_bytes() == original_parquet_bytes
    assert (snap_dir / "metadata.json").read_text(encoding="utf-8") == original_metadata_text

    # Skipped `run --dry-run` also reports the preserved local file's checksum.
    rc_run_skip = main(
        [
            "run",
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
            "--dry-run",
            "--json",
        ]
    )
    assert rc_run_skip == 0
    run_skip_out = json.loads(capsys.readouterr().out)
    assert run_skip_out["should_publish"] is False
    assert run_skip_out["parquet_sha256"] == first_out["parquet_sha256"]
    assert run_skip_out["parquet_bytes"] == first_out["parquet_bytes"]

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


def test_cli_run_repairs_s3_mirror_from_accepted_hf_snapshot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from dohmh_archive import cli
    from dohmh_archive.manifest import PublishDecision, empty_manifest, update_manifest
    from dohmh_archive.publish import PublishResult

    csv_path = _write_csv(tmp_path / "source.csv", SAMPLE_ROWS)
    out_dir = tmp_path / "out"
    download_calls: list[dict[str, object]] = []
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
            head_sha="hfheadsha999",
        )

    def _fake_download_hf(**kwargs: object) -> cli.SnapshotBuildResult:
        download_calls.append(dict(kwargs))
        dest_dir = kwargs["destination_dir"]
        assert isinstance(dest_dir, Path)
        snap_dir = dest_dir / "snapshots" / "record_date=2026-12-04"
        snap_dir.mkdir(parents=True, exist_ok=True)
        pq_path = snap_dir / "inspections.parquet"
        meta_path = snap_dir / "metadata.json"
        pq_path.write_bytes(b"ACCEPTED_HF_BYTES")
        meta_path.write_text(
            json.dumps(
                {
                    "record_date": "2026-12-04",
                    "row_count": 2,
                    "distinct_camis": 2,
                    "source": {"csv_sha256": "samehash", "csv_bytes": 100},
                }
            ),
            encoding="utf-8",
        )
        return cli.load_snapshot_result(snap_dir)

    def _fake_mirror(**kwargs: object) -> tuple[str, ...]:
        snap = kwargs["snapshot"]
        assert isinstance(snap, cli.SnapshotBuildResult)
        mirror_calls.append({"parquet_bytes_content": snap.parquet_path.read_bytes()})
        return (
            "dohmh/snapshots/record_date=2026-12-04/inspections.parquet",
            "dohmh/manifest.json",
        )

    monkeypatch.setattr(cli, "publish_to_huggingface", _fake_publish_hf)
    monkeypatch.setattr(cli, "download_hf_snapshot", _fake_download_hf)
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
    assert len(download_calls) == 1
    assert download_calls[0]["revision"] == "hfheadsha999"
    assert mirror_calls == [{"parquet_bytes_content": b"ACCEPTED_HF_BYTES"}]
    assert len(out["source_coop_mirrored_keys"]) == 2
