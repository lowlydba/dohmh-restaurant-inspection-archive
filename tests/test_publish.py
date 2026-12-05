"""Tests for Hugging Face publishing, Dataset Card YAML, and Source Cooperative S3 mirroring."""

from __future__ import annotations

import io
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, override

import httpx2
import pytest
import yaml
from huggingface_hub.errors import (
    LocalEntryNotFoundError,
    RemoteEntryNotFoundError,
    RepositoryNotFoundError,
)

from dohmh_archive.dataset_card import render_dataset_card
from dohmh_archive.manifest import empty_manifest, update_manifest
from dohmh_archive.publish import (
    download_hf_snapshot,
    mirror_to_source_coop,
    parse_s3_uri,
    publish_to_huggingface,
    stage_local_archive,
)
from dohmh_archive.transform import SnapshotBuildResult


def _build_local_fake_snapshot(
    tmp_path: Path, record_date: str, csv_sha: str
) -> SnapshotBuildResult:
    snap_dir = tmp_path / "snapshots" / f"record_date={record_date}"
    snap_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = snap_dir / "inspections.parquet"
    metadata_path = snap_dir / "metadata.json"
    parquet_path.write_bytes(b"PAR1fake")
    metadata = {
        "record_date": record_date,
        "row_count": 294754,
        "distinct_camis": 31526,
        "source": {
            "fetched_at": "2026-12-04T14:00:00Z",
            "csv_sha256": csv_sha,
            "csv_bytes": 1000,
            "view_metadata": {"rowsUpdatedAt": 1796425985},
        },
    }
    metadata_path.write_text(json.dumps(metadata), encoding="utf-8")
    return SnapshotBuildResult(
        record_date=record_date,
        parquet_path=parquet_path,
        metadata_path=metadata_path,
        parquet_sha256="pqsha",
        parquet_bytes=8,
        csv_sha256=csv_sha,
        csv_bytes=1000,
        row_count=294754,
        distinct_camis=31526,
        metadata=metadata,
    )


def test_dataset_card_yaml_exposes_only_latest_parquet(tmp_path: Path) -> None:
    snap = _build_local_fake_snapshot(tmp_path, "2026-12-04", "csv-1")
    manifest = update_manifest(empty_manifest(), snap)

    card = render_dataset_card(
        hf_repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        manifest=manifest,
    )

    parts = card.split("---\n")
    frontmatter = yaml.safe_load(parts[1])
    assert frontmatter["license"] == "other"
    assert frontmatter["license_name"] == "nyc-open-data-terms-of-use"
    assert (
        frontmatter["license_link"]
        == "https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje"
    )
    assert frontmatter["configs"] == [
        {
            "config_name": "default",
            "data_files": [{"split": "latest", "path": "latest/inspections.parquet"}],
        }
    ]


@dataclass
class _FakeCommitInfo:
    commit_url: str


@dataclass
class _FakeRepoInfo:
    sha: str


class _FakeHfApi:
    def __init__(
        self,
        existing_manifest: dict[str, Any] | None,
        tmp_path: Path,
        head_sha: str | None = "deadbeef1234567890",
    ) -> None:
        self._existing_manifest = existing_manifest
        self._tmp_path = tmp_path
        self._head_sha = head_sha
        self.created_repos: list[str] = []
        self.download_revisions: list[str | None] = []
        self.commits: list[dict[str, Any]] = []

    def create_repo(
        self,
        *,
        repo_id: str,
        repo_type: str,
        exist_ok: bool,
        private: bool,
    ) -> None:
        self.created_repos.append(repo_id)
        if self._head_sha is None:
            self._head_sha = "initialcommit0000"

    def repo_info(self, *, repo_id: str, repo_type: str) -> _FakeRepoInfo:
        if self._head_sha is None:
            response = httpx2.Response(404, request=httpx2.Request("GET", "https://huggingface.co"))
            raise RepositoryNotFoundError("repo not found", response=response)
        return _FakeRepoInfo(sha=self._head_sha)

    def hf_hub_download(
        self,
        *,
        repo_id: str,
        filename: str,
        repo_type: str,
        revision: str | None = None,
    ) -> str:
        self.download_revisions.append(revision)
        if self._existing_manifest is None:
            response = httpx2.Response(404, request=httpx2.Request("GET", "https://huggingface.co"))
            raise RemoteEntryNotFoundError("not found", response=response)
        path = self._tmp_path / "remote_manifest.json"
        path.write_text(json.dumps(self._existing_manifest), encoding="utf-8")
        return str(path)

    def create_commit(
        self,
        *,
        repo_id: str,
        repo_type: str,
        operations: list[Any],
        commit_message: str,
        parent_commit: str | None = None,
    ) -> _FakeCommitInfo:
        self.commits.append(
            {
                "repo_id": repo_id,
                "repo_type": repo_type,
                "paths": [op.path_in_repo for op in operations],
                "commit_message": commit_message,
                "parent_commit": parent_commit,
            }
        )
        return _FakeCommitInfo(commit_url=f"https://huggingface.co/datasets/{repo_id}/commit/abc")


def test_publish_to_huggingface_uploads_expected_files(tmp_path: Path) -> None:
    snap = _build_local_fake_snapshot(tmp_path, "2026-12-04", "csv-1")
    fake_api = _FakeHfApi(existing_manifest=None, tmp_path=tmp_path, head_sha="abc123head")

    result = publish_to_huggingface(
        snapshot=snap,
        repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        api=fake_api,
    )

    assert result.published is True
    assert result.commit_url is not None
    assert fake_api.created_repos == []
    assert fake_api.download_revisions == ["abc123head"]
    assert len(fake_api.commits) == 1
    assert fake_api.commits[0]["parent_commit"] == "abc123head"
    assert set(fake_api.commits[0]["paths"]) == {
        "snapshots/record_date=2026-12-04/inspections.parquet",
        "snapshots/record_date=2026-12-04/metadata.json",
        "latest/inspections.parquet",
        "manifest.json",
        "README.md",
    }


def test_publish_to_huggingface_refuses_latest_update_when_forbidden(tmp_path: Path) -> None:
    snap = _build_local_fake_snapshot(tmp_path, "2026-12-04", "csv-1")
    fake_api = _FakeHfApi(existing_manifest=None, tmp_path=tmp_path)

    with pytest.raises(ValueError, match="not older than the archived latest"):
        publish_to_huggingface(
            snapshot=snap,
            repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
            api=fake_api,
            allow_update_latest=False,
        )
    assert fake_api.commits == []


def test_publish_to_huggingface_backfills_older_snapshot_without_touching_latest(
    tmp_path: Path,
) -> None:
    newer = _build_local_fake_snapshot(tmp_path / "new", "2026-12-04", "csv-new")
    older = _build_local_fake_snapshot(tmp_path / "old", "2020-01-01", "csv-old")
    existing = update_manifest(empty_manifest(), newer)
    fake_api = _FakeHfApi(existing_manifest=existing, tmp_path=tmp_path)

    result = publish_to_huggingface(
        snapshot=older,
        repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        api=fake_api,
        allow_update_latest=False,
    )

    assert result.published is True
    assert "latest/inspections.parquet" not in fake_api.commits[0]["paths"]
    assert result.manifest["latest_record_date"] == "2026-12-04"


def test_publish_to_huggingface_creates_missing_repo(tmp_path: Path) -> None:
    snap = _build_local_fake_snapshot(tmp_path, "2026-12-04", "csv-1")
    fake_api = _FakeHfApi(existing_manifest=None, tmp_path=tmp_path, head_sha=None)

    result = publish_to_huggingface(
        snapshot=snap,
        repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        api=fake_api,
    )

    assert result.published is True
    assert fake_api.created_repos == ["lowlydba/nyc-dohmh-restaurant-inspections"]
    assert fake_api.commits[0]["parent_commit"] == "initialcommit0000"


def test_publish_to_huggingface_skips_when_already_archived(tmp_path: Path) -> None:
    snap = _build_local_fake_snapshot(tmp_path, "2026-12-04", "csv-1")
    existing = update_manifest(empty_manifest(), snap)
    fake_api = _FakeHfApi(existing_manifest=existing, tmp_path=tmp_path)

    result = publish_to_huggingface(
        snapshot=snap,
        repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        api=fake_api,
    )

    assert result.published is False
    assert fake_api.commits == []


class _FakeS3Client:
    def __init__(self, objects: dict[str, bytes] | None = None) -> None:
        self.objects: dict[str, bytes] = dict(objects or {})
        self.uploads: list[tuple[str, str, str]] = []

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        if Key not in self.objects:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objects[Key])}

    def upload_file(
        self,
        Filename: str,
        Bucket: str,
        Key: str,
        ExtraArgs: dict[str, Any] | None = None,
    ) -> None:
        content_type = (ExtraArgs or {}).get("ContentType", "")
        self.objects[Key] = Path(Filename).read_bytes()
        self.uploads.append((Bucket, Key, content_type))


def test_mirror_to_source_coop_tracks_own_manifest_and_latest(
    tmp_path: Path,
) -> None:
    snap_new = _build_local_fake_snapshot(tmp_path / "b", "2026-12-04", "csv-2")
    snap_old = _build_local_fake_snapshot(tmp_path / "a", "2026-12-01", "csv-1")
    fake_s3 = _FakeS3Client()

    keys_new = mirror_to_source_coop(
        snapshot=snap_new,
        s3_uri="s3://us-west-2.opendata.source.coop/lowlydba/dohmh-inspections",
        hf_repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        s3_client=fake_s3,
    )

    assert set(keys_new) == {
        "lowlydba/dohmh-inspections/snapshots/record_date=2026-12-04/inspections.parquet",
        "lowlydba/dohmh-inspections/snapshots/record_date=2026-12-04/metadata.json",
        "lowlydba/dohmh-inspections/latest/inspections.parquet",
        "lowlydba/dohmh-inspections/manifest.json",
        "lowlydba/dohmh-inspections/README.md",
    }
    assert keys_new[-1] == "lowlydba/dohmh-inspections/manifest.json"
    s3_manifest = json.loads(
        fake_s3.objects["lowlydba/dohmh-inspections/manifest.json"].decode("utf-8")
    )
    assert [s["record_date"] for s in s3_manifest["snapshots"]] == ["2026-12-04"]

    # Re-mirroring the same date skips.
    skipped_keys = mirror_to_source_coop(
        snapshot=snap_new,
        s3_uri="s3://us-west-2.opendata.source.coop/lowlydba/dohmh-inspections",
        hf_repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        s3_client=fake_s3,
    )
    assert skipped_keys == ()

    # Mirroring an older snapshot uploads it without clobbering latest/.
    keys_old = mirror_to_source_coop(
        snapshot=snap_old,
        s3_uri="s3://us-west-2.opendata.source.coop/lowlydba/dohmh-inspections",
        hf_repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        s3_client=fake_s3,
    )
    assert "lowlydba/dohmh-inspections/latest/inspections.parquet" not in keys_old
    assert keys_old[-1] == "lowlydba/dohmh-inspections/manifest.json"
    s3_manifest_after = json.loads(
        fake_s3.objects["lowlydba/dohmh-inspections/manifest.json"].decode("utf-8")
    )
    assert [s["record_date"] for s in s3_manifest_after["snapshots"]] == [
        "2026-12-01",
        "2026-12-04",
    ]
    assert s3_manifest_after["latest_record_date"] == "2026-12-04"


def test_download_hf_snapshot_fetches_pinned_revision(tmp_path: Path) -> None:
    src_snap = _build_local_fake_snapshot(tmp_path / "remote", "2026-12-04", "csv-1")

    class _DownloadHfApi(_FakeHfApi):
        @override
        def hf_hub_download(
            self,
            *,
            repo_id: str,
            filename: str,
            repo_type: str,
            revision: str | None = None,
        ) -> str:
            self.download_revisions.append(revision)
            if filename.endswith("inspections.parquet"):
                return str(src_snap.parquet_path)
            if filename.endswith("metadata.json"):
                return str(src_snap.metadata_path)
            response = httpx2.Response(404, request=httpx2.Request("GET", "https://huggingface.co"))
            raise RemoteEntryNotFoundError(filename, response=response)

    api = _DownloadHfApi(existing_manifest=None, tmp_path=tmp_path)
    downloaded = download_hf_snapshot(
        repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        record_date="2026-12-04",
        destination_dir=tmp_path / "dl",
        revision="pinnedsha123",
        api=api,
    )

    assert api.download_revisions == ["pinnedsha123", "pinnedsha123"]
    assert downloaded.record_date == "2026-12-04"
    assert downloaded.parquet_path.read_bytes() == b"PAR1fake"


def test_stage_local_archive_tracks_only_installed_snapshots(tmp_path: Path) -> None:
    snap = _build_local_fake_snapshot(tmp_path / "stage", "2026-12-04", "csv-2")
    out_dir = tmp_path / "out"

    dest_pq, dest_meta = stage_local_archive(
        snapshot=snap,
        output_dir=out_dir,
        hf_repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
    )

    assert dest_pq.exists()
    assert dest_meta.exists()
    local_manifest = json.loads((out_dir / "manifest.json").read_text(encoding="utf-8"))
    assert [s["record_date"] for s in local_manifest["snapshots"]] == ["2026-12-04"]
    assert local_manifest["latest_record_date"] == "2026-12-04"


def test_fetch_hf_manifest_propagates_local_entry_not_found(tmp_path: Path) -> None:
    snap = _build_local_fake_snapshot(tmp_path, "2026-12-04", "csv-1")

    class _NetworkFailureHfApi(_FakeHfApi):
        @override
        def hf_hub_download(
            self,
            *,
            repo_id: str,
            filename: str,
            repo_type: str,
            revision: str | None = None,
        ) -> str:
            raise LocalEntryNotFoundError("connection timed out")

    api = _NetworkFailureHfApi(existing_manifest=None, tmp_path=tmp_path)
    with pytest.raises(LocalEntryNotFoundError, match="connection timed out"):
        publish_to_huggingface(
            snapshot=snap,
            repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
            api=api,
        )
    assert api.commits == []


def test_stage_local_archive_does_not_write_manifest_if_latest_copy_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import shutil

    from dohmh_archive import publish

    snap = _build_local_fake_snapshot(tmp_path / "stage", "2026-12-04", "csv-1")
    out_dir = tmp_path / "out"
    real_copy2 = shutil.copy2

    def _failing_copy2(src: str | Path, dst: str | Path, *args: Any, **kwargs: Any) -> Any:
        if "latest" in Path(dst).parts:
            raise OSError("no space left on device")
        return real_copy2(src, dst, *args, **kwargs)

    monkeypatch.setattr(publish.shutil, "copy2", _failing_copy2)

    with pytest.raises(OSError, match="no space left on device"):
        stage_local_archive(
            snapshot=snap,
            output_dir=out_dir,
            hf_repo_id="lowlydba/nyc-dohmh-restaurant-inspections",
        )

    assert not (out_dir / "manifest.json").exists()
    assert not (out_dir / "latest" / "inspections.parquet").exists()


def test_parse_s3_uri_rejects_invalid_scheme() -> None:
    with pytest.raises(ValueError, match="s3://bucket/prefix"):
        parse_s3_uri("https://data.source.coop/lowlydba/dohmh")
