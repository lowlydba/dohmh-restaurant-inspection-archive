"""Publish snapshots to Hugging Face and optionally mirror to Source Cooperative."""

from __future__ import annotations

import json
import logging
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlparse

from huggingface_hub import CommitOperationAdd, HfApi
from huggingface_hub.errors import (
    HfHubHTTPError,
    RemoteEntryNotFoundError,
    RepositoryNotFoundError,
)

from dohmh_archive.dataset_card import render_dataset_card
from dohmh_archive.manifest import (
    PublishDecision,
    empty_manifest,
    evaluate_publish_decision,
    load_manifest,
    save_manifest,
    update_manifest,
)
from dohmh_archive.transform import SnapshotBuildResult, load_snapshot_result

logger = logging.getLogger(__name__)


class HfApiProtocol(Protocol):
    """Subset of ``huggingface_hub.HfApi`` used by the publish functions.

    Pass any object with these methods, such as a fake, as the ``api`` argument
    to avoid contacting the Hub.
    """

    def create_repo(
        self,
        *,
        repo_id: str,
        repo_type: str,
        exist_ok: bool,
        private: bool,
    ) -> Any: ...

    def repo_info(
        self,
        *,
        repo_id: str,
        repo_type: str,
    ) -> Any: ...

    def hf_hub_download(
        self,
        *,
        repo_id: str,
        filename: str,
        repo_type: str,
        revision: str | None = None,
    ) -> str: ...

    def create_commit(
        self,
        *,
        repo_id: str,
        repo_type: str,
        operations: list[CommitOperationAdd],
        commit_message: str,
        parent_commit: str | None = None,
    ) -> Any: ...


class S3ClientProtocol(Protocol):
    """Subset of a ``boto3`` S3 client used by the mirror functions.

    Pass any object with these methods, such as a fake, as the ``s3_client``
    argument to avoid contacting S3.
    """

    def get_object(
        self,
        *,
        Bucket: str,
        Key: str,
    ) -> dict[str, Any]: ...

    def upload_file(
        self,
        Filename: str,
        Bucket: str,
        Key: str,
        ExtraArgs: dict[str, Any] | None = None,
    ) -> Any: ...


@dataclass(frozen=True)
class PublishResult:
    """Result returned after evaluating and publishing a snapshot to Hugging Face.

    Attributes:
        published: Whether a commit was made.
        decision: The publish decision that was applied.
        manifest: Manifest after this call. It is the updated manifest after a
            successful publish and on a dry run that would publish, and the
            original remote manifest when the publish is skipped.
        commit_url: URL of the Hub commit, if one was created.
        head_sha: Hub repo HEAD SHA read before publishing, or the new commit
            SHA after a successful publish.
        mirrored_keys: S3 object keys uploaded by the mirror step.
    """

    published: bool
    decision: PublishDecision
    manifest: dict[str, Any]
    commit_url: str | None = None
    head_sha: str | None = None
    mirrored_keys: tuple[str, ...] = ()


def fetch_hf_head_sha(api: HfApiProtocol, repo_id: str) -> str | None:
    """Return the current HEAD commit SHA of a Hugging Face dataset repo, or None if absent.

    Args:
        api: Hugging Face API client.
        repo_id: Dataset repo ID, such as ``user/dataset``.

    Returns:
        The HEAD SHA, or ``None`` if the repo does not exist or reports no SHA.

    Raises:
        HfHubHTTPError: For HTTP errors other than 404.
    """
    try:
        info = api.repo_info(repo_id=repo_id, repo_type="dataset")
    except RepositoryNotFoundError:
        return None
    except HfHubHTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            return None
        raise
    sha = getattr(info, "sha", None)
    return str(sha) if sha else None


def fetch_hf_manifest(
    api: HfApiProtocol,
    repo_id: str,
    *,
    revision: str | None = None,
) -> dict[str, Any]:
    """Download manifest.json from Hugging Face if it exists, otherwise return an empty manifest.

    Args:
        api: Hugging Face API client.
        repo_id: Dataset repo ID, such as ``user/dataset``.
        revision: Commit SHA or branch to read from. Defaults to the main branch.

    Returns:
        The remote manifest, or ``empty_manifest()`` if the repo or file is missing.

    Raises:
        HfHubHTTPError: For HTTP errors other than 404.
    """
    logger.info("Checking remote manifest.json on Hugging Face dataset %s", repo_id)
    try:
        local_path = api.hf_hub_download(
            repo_id=repo_id,
            filename="manifest.json",
            repo_type="dataset",
            revision=revision,
        )
    except (RemoteEntryNotFoundError, RepositoryNotFoundError):
        logger.info("No existing remote manifest.json found; starting new manifest")
        return empty_manifest()
    except HfHubHTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            logger.info("No existing remote manifest.json found; starting new manifest")
            return empty_manifest()
        raise

    manifest: dict[str, Any] = json.loads(Path(local_path).read_text(encoding="utf-8"))
    logger.info(
        "Loaded remote manifest.json (%d snapshots, latest=%s)",
        len(manifest.get("snapshots", [])),
        manifest.get("latest_record_date"),
    )
    return manifest


def build_hf_commit_operations(
    *,
    snapshot: SnapshotBuildResult,
    manifest_path: Path,
    dataset_card_path: Path,
    update_latest: bool,
) -> list[CommitOperationAdd]:
    """Build the list of Hugging Face Hub commit operations for a snapshot upload.

    Args:
        snapshot: Built snapshot whose Parquet and metadata files are uploaded.
        manifest_path: Local ``manifest.json`` to upload.
        dataset_card_path: Local ``README.md`` Dataset Card to upload.
        update_latest: Also upload the Parquet file as ``latest/inspections.parquet``.

    Returns:
        The ``CommitOperationAdd`` entries, in upload order.
    """
    ops: list[CommitOperationAdd] = [
        CommitOperationAdd(
            path_in_repo=f"snapshots/record_date={snapshot.record_date}/inspections.parquet",
            path_or_fileobj=str(snapshot.parquet_path),
        ),
        CommitOperationAdd(
            path_in_repo=f"snapshots/record_date={snapshot.record_date}/metadata.json",
            path_or_fileobj=str(snapshot.metadata_path),
        ),
        CommitOperationAdd(
            path_in_repo="manifest.json",
            path_or_fileobj=str(manifest_path),
        ),
        CommitOperationAdd(
            path_in_repo="README.md",
            path_or_fileobj=str(dataset_card_path),
        ),
    ]
    if update_latest:
        ops.append(
            CommitOperationAdd(
                path_in_repo="latest/inspections.parquet",
                path_or_fileobj=str(snapshot.parquet_path),
            )
        )
    return ops


def publish_to_huggingface(
    *,
    snapshot: SnapshotBuildResult,
    repo_id: str,
    token: str | None = None,
    force: bool = False,
    dry_run: bool = False,
    ensure_repo: bool = True,
    allow_update_latest: bool = True,
    api: HfApiProtocol | None = None,
) -> PublishResult:
    """Commit a snapshot, updated manifest.json, and Dataset Card to Hugging Face Hub.

    The manifest read and the commit are pinned to the Hub repo's HEAD SHA, so a
    concurrent publish cannot silently overwrite ``manifest.json``. The pin does
    not apply when the repo has no commits yet (a dry run on a missing repo, or
    ``ensure_repo=False``).

    Args:
        snapshot: Built snapshot to publish.
        repo_id: Dataset repo ID, such as ``user/dataset``.
        token: Hub token. When unset, ``huggingface_hub`` resolves credentials
            from the environment.
        force: Publish even if the snapshot is already archived.
        dry_run: Evaluate the decision without creating a repo or committing.
        ensure_repo: Create the dataset repo if it does not exist.
        allow_update_latest: When False, refuse a snapshot that would become the
            latest one instead of moving ``latest/`` and the manifest past it. Backfills
            of older captures pass False.
        api: Hugging Face API client. Defaults to ``HfApi(token=token)``.

    Returns:
        A ``PublishResult``. ``published`` is False when the manifest decision
        declines the snapshot or on a dry run.

    Raises:
        ValueError: If ``allow_update_latest`` is False and the snapshot is not
            older than the archived latest.
        HfHubHTTPError: If a Hub request fails.
    """
    # Leave token=None when unset so huggingface_hub resolves HF_OIDC_RESOURCE before HF_TOKEN.
    hf_api: HfApiProtocol = api or HfApi(token=token)

    # Pin manifest read and commit to one HEAD SHA so concurrent runs cannot clobber manifest.json.
    parent_commit = fetch_hf_head_sha(hf_api, repo_id)
    if parent_commit is None and ensure_repo and not dry_run:
        logger.info("Creating Hugging Face dataset repo %s", repo_id)
        hf_api.create_repo(repo_id=repo_id, repo_type="dataset", exist_ok=True, private=False)
        parent_commit = fetch_hf_head_sha(hf_api, repo_id)

    current_manifest = fetch_hf_manifest(hf_api, repo_id, revision=parent_commit)
    decision = evaluate_publish_decision(
        current_manifest,
        record_date=snapshot.record_date,
        csv_sha256=snapshot.csv_sha256,
        force=force,
    )
    if not decision.should_publish:
        logger.info("Skipping Hugging Face publish: %s", decision.reason)
        return PublishResult(
            published=False,
            decision=decision,
            manifest=current_manifest,
            head_sha=parent_commit,
        )

    if not allow_update_latest and decision.update_latest:
        raise ValueError(
            f"record_date {snapshot.record_date} is not older than the archived latest "
            f"({current_manifest.get('latest_record_date')}); refusing to change latest/ metadata "
            "without updating latest/inspections.parquet"
        )

    updated_manifest = update_manifest(current_manifest, snapshot)

    if dry_run:
        logger.info(
            "Dry run: would publish record_date=%s to Hugging Face dataset %s (update_latest=%s)",
            snapshot.record_date,
            repo_id,
            decision.update_latest,
        )
        return PublishResult(
            published=False,
            decision=decision,
            manifest=updated_manifest,
            head_sha=parent_commit,
        )

    with tempfile.TemporaryDirectory(prefix="dohmh-hf-stage-") as tmp:
        stage_dir = Path(tmp)
        manifest_path = stage_dir / "manifest.json"
        save_manifest(updated_manifest, manifest_path)

        dataset_card_path = stage_dir / "README.md"
        dataset_card_path.write_text(
            render_dataset_card(hf_repo_id=repo_id, manifest=updated_manifest),
            encoding="utf-8",
        )

        operations = build_hf_commit_operations(
            snapshot=snapshot,
            manifest_path=manifest_path,
            dataset_card_path=dataset_card_path,
            update_latest=decision.update_latest,
        )

        logger.info(
            "Uploading %d files to Hugging Face dataset %s (record_date=%s, update_latest=%s)",
            len(operations),
            repo_id,
            snapshot.record_date,
            decision.update_latest,
        )
        commit_info = hf_api.create_commit(
            repo_id=repo_id,
            repo_type="dataset",
            operations=operations,
            commit_message=f"Archive DOHMH inspection snapshot {snapshot.record_date}",
            parent_commit=parent_commit,
        )

    commit_url = getattr(commit_info, "commit_url", None)
    commit_oid = getattr(commit_info, "oid", None)
    new_head_sha = str(commit_oid) if commit_oid else parent_commit
    logger.info("Published record_date=%s to Hugging Face: %s", snapshot.record_date, commit_url)
    return PublishResult(
        published=True,
        decision=decision,
        manifest=updated_manifest,
        commit_url=commit_url,
        head_sha=new_head_sha,
    )


def download_hf_snapshot(
    *,
    repo_id: str,
    record_date: str,
    destination_dir: Path,
    revision: str | None = None,
    token: str | None = None,
    api: HfApiProtocol | None = None,
) -> SnapshotBuildResult:
    """Download an accepted dated Parquet and metadata.json from a pinned HF revision.

    Args:
        repo_id: Dataset repo ID, such as ``user/dataset``.
        record_date: ``YYYY-MM-DD`` record date of the snapshot to download.
        destination_dir: Archive root. Files land in
            ``snapshots/record_date=<date>/`` beneath it.
        revision: Commit SHA or branch to read from. Defaults to the main branch.
        token: Hub token. When unset, ``huggingface_hub`` resolves credentials
            from the environment.
        api: Hugging Face API client. Defaults to ``HfApi(token=token)``.

    Returns:
        A ``SnapshotBuildResult`` loaded from the copied files.

    Raises:
        HfHubHTTPError: If a Hub request fails, including a missing snapshot.
    """
    hf_api: HfApiProtocol = api or HfApi(token=token)
    logger.info(
        "Downloading accepted snapshot record_date=%s from Hugging Face dataset %s (revision=%s)",
        record_date,
        repo_id,
        revision or "main",
    )
    parquet_src = hf_api.hf_hub_download(
        repo_id=repo_id,
        filename=f"snapshots/record_date={record_date}/inspections.parquet",
        repo_type="dataset",
        revision=revision,
    )
    metadata_src = hf_api.hf_hub_download(
        repo_id=repo_id,
        filename=f"snapshots/record_date={record_date}/metadata.json",
        repo_type="dataset",
        revision=revision,
    )
    snap_dir = destination_dir / "snapshots" / f"record_date={record_date}"
    snap_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(parquet_src, snap_dir / "inspections.parquet")
    shutil.copy2(metadata_src, snap_dir / "metadata.json")
    return load_snapshot_result(snap_dir)


def parse_s3_uri(s3_uri: str) -> tuple[str, str]:
    """Split an ``s3://bucket/prefix`` URI into ``(bucket, prefix)``.

    Args:
        s3_uri: URI with the ``s3`` scheme and a bucket name.

    Returns:
        The bucket and the prefix with surrounding slashes removed. The prefix
        is empty when the URI names only a bucket.

    Raises:
        ValueError: If the scheme is not ``s3`` or the bucket is missing.

    Examples:
        >>> from dohmh_archive.publish import parse_s3_uri
        >>> parse_s3_uri("s3://my-bucket/some/prefix/")
        ('my-bucket', 'some/prefix')
        >>> parse_s3_uri("s3://my-bucket")
        ('my-bucket', '')
    """
    parsed = urlparse(s3_uri)
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Expected s3://bucket/prefix URI, got: {s3_uri!r}")
    bucket = parsed.netloc
    prefix = parsed.path.strip("/")
    return bucket, prefix


def _join_s3_key(prefix: str, relative_path: str) -> str:
    clean_rel = relative_path.lstrip("/")
    return f"{prefix}/{clean_rel}" if prefix else clean_rel


def _is_s3_missing_error(exc: Exception) -> bool:
    if isinstance(exc, (FileNotFoundError, KeyError)):
        return True
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        code = str(response.get("Error", {}).get("Code", ""))
        status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return code in {"NoSuchKey", "404", "NotFound"} or (
            isinstance(status, int) and status == 404
        )
    return False


def fetch_s3_manifest(
    client: S3ClientProtocol,
    bucket: str,
    prefix: str,
) -> dict[str, Any]:
    """Download manifest.json from an S3 mirror if present, otherwise return an empty manifest.

    Args:
        client: S3 client exposing ``get_object``.
        bucket: Bucket name.
        prefix: Key prefix of the mirror. May be empty.

    Returns:
        The mirror manifest, or ``empty_manifest()`` if the object does not exist.

    Raises:
        Exception: Any client error other than a missing-object error is re-raised.
    """
    key = _join_s3_key(prefix, "manifest.json")
    logger.info("Checking remote manifest.json at s3://%s/%s", bucket, key)
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except Exception as exc:
        if _is_s3_missing_error(exc):
            logger.info("No existing mirror manifest.json at s3://%s/%s", bucket, key)
            return empty_manifest()
        raise

    body = response["Body"].read()
    raw_text = body.decode("utf-8") if isinstance(body, (bytes, bytearray)) else str(body)
    manifest: dict[str, Any] = json.loads(raw_text)
    logger.info(
        "Loaded mirror manifest.json (%d snapshots, latest=%s)",
        len(manifest.get("snapshots", [])),
        manifest.get("latest_record_date"),
    )
    return manifest


def _build_s3_client(
    *,
    endpoint_url: str | None,
    region_name: str | None,
) -> S3ClientProtocol:
    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError(
            "boto3 is required for Source Cooperative mirroring; "
            "install with 'uv sync --extra mirror'"
        ) from exc
    client_kwargs: dict[str, Any] = {}
    if endpoint_url is not None and endpoint_url != "":
        client_kwargs["endpoint_url"] = endpoint_url
    if region_name is not None and region_name != "":
        client_kwargs["region_name"] = region_name
    return boto3.client("s3", **client_kwargs)


def mirror_to_source_coop(
    *,
    snapshot: SnapshotBuildResult,
    s3_uri: str,
    hf_repo_id: str,
    endpoint_url: str | None = None,
    region_name: str | None = None,
    dry_run: bool = False,
    force: bool = False,
    s3_client: S3ClientProtocol | None = None,
) -> tuple[str, ...]:
    """Upload snapshot artifacts, Dataset Card, and manifest.json to an S3 mirror.

    Args:
        snapshot: Built snapshot to mirror.
        s3_uri: Mirror location as ``s3://bucket/prefix``.
        hf_repo_id: Hugging Face dataset repo ID rendered into the Dataset Card.
        endpoint_url: Custom S3 endpoint, such as Source Cooperative's.
        region_name: AWS region name.
        dry_run: Build the upload list and return its keys without uploading.
        force: Mirror even if the snapshot is already archived.
        s3_client: S3 client. Built from the environment when omitted.

    Returns:
        The S3 keys uploaded (or that would be uploaded on a dry run). The tuple
        is empty when the mirror manifest already holds the record date, or its
        latest snapshot has the same CSV hash. Those checks are skipped when
        ``force`` is true, and also on a dry run without ``s3_client``, which
        never reads the remote manifest. A dry-run key list in that case is not
        aware of remote state.

    Raises:
        ValueError: If ``s3_uri`` is not a valid ``s3://`` URI.
        RuntimeError: If no ``s3_client`` is given and ``boto3`` is not installed.
    """
    bucket, prefix = parse_s3_uri(s3_uri)

    client: S3ClientProtocol | None = s3_client
    if client is None and not dry_run:
        client = _build_s3_client(endpoint_url=endpoint_url, region_name=region_name)

    if client is not None:
        mirror_manifest = fetch_s3_manifest(client, bucket, prefix)
        mirror_decision = evaluate_publish_decision(
            mirror_manifest,
            record_date=snapshot.record_date,
            csv_sha256=snapshot.csv_sha256,
            force=force,
        )
        if not mirror_decision.should_publish:
            logger.info("Skipping Source Cooperative mirror: %s", mirror_decision.reason)
            return ()
    else:
        mirror_manifest = empty_manifest()

    updated_mirror_manifest = update_manifest(mirror_manifest, snapshot)
    mirror_update_latest = updated_mirror_manifest["latest_record_date"] == snapshot.record_date

    with tempfile.TemporaryDirectory(prefix="dohmh-sc-stage-") as tmp:
        stage_dir = Path(tmp)
        manifest_path = stage_dir / "manifest.json"
        save_manifest(updated_mirror_manifest, manifest_path)

        dataset_card_path = stage_dir / "README.md"
        dataset_card_path.write_text(
            render_dataset_card(hf_repo_id=hf_repo_id, manifest=updated_mirror_manifest),
            encoding="utf-8",
        )

        # Upload manifest.json last so an interrupted mirror leaves it missing and repairable.
        uploads: list[tuple[Path, str, str]] = [
            (
                snapshot.parquet_path,
                _join_s3_key(
                    prefix, f"snapshots/record_date={snapshot.record_date}/inspections.parquet"
                ),
                "application/vnd.apache.parquet",
            ),
            (
                snapshot.metadata_path,
                _join_s3_key(prefix, f"snapshots/record_date={snapshot.record_date}/metadata.json"),
                "application/json",
            ),
            (
                dataset_card_path,
                _join_s3_key(prefix, "README.md"),
                "text/markdown; charset=utf-8",
            ),
        ]
        if mirror_update_latest:
            uploads.append(
                (
                    snapshot.parquet_path,
                    _join_s3_key(prefix, "latest/inspections.parquet"),
                    "application/vnd.apache.parquet",
                )
            )
        uploads.append(
            (
                manifest_path,
                _join_s3_key(prefix, "manifest.json"),
                "application/json",
            )
        )

        uploaded_keys = tuple(key for _, key, _ in uploads)
        if dry_run:
            logger.info(
                "Dry run: would mirror %d objects to s3://%s (%s)",
                len(uploaded_keys),
                bucket,
                ", ".join(uploaded_keys),
            )
            return uploaded_keys

        assert client is not None
        logger.info("Mirroring %d objects to s3://%s", len(uploads), bucket)
        for local_file, key, content_type in uploads:
            logger.info("Uploading s3://%s/%s", bucket, key)
            client.upload_file(
                str(local_file),
                bucket,
                key,
                ExtraArgs={"ContentType": content_type},
            )

    logger.info("Mirrored %d objects to s3://%s", len(uploaded_keys), bucket)
    return uploaded_keys


def _copy_atomic(src: Path, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest.with_suffix(dest.suffix + ".part")
    try:
        shutil.copy2(src, tmp_path)
        tmp_path.replace(dest)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def stage_local_archive(
    *,
    snapshot: SnapshotBuildResult,
    output_dir: Path,
    hf_repo_id: str,
) -> tuple[Path, Path]:
    """Install dated snapshot files and update output_dir's own manifest, README, and latest/.

    Args:
        snapshot: Built snapshot to install.
        output_dir: Archive root that receives the snapshot, ``manifest.json``,
            ``README.md``, and ``latest/``.
        hf_repo_id: Hugging Face dataset repo ID rendered into the Dataset Card.

    Returns:
        A ``(parquet_path, metadata_path)`` tuple of the installed dated snapshot files.
    """
    snapshot_dir = output_dir / "snapshots" / f"record_date={snapshot.record_date}"
    snapshot_dir.mkdir(parents=True, exist_ok=True)

    dest_parquet = snapshot_dir / "inspections.parquet"
    dest_metadata = snapshot_dir / "metadata.json"
    if snapshot.parquet_path.resolve() != dest_parquet.resolve():
        _copy_atomic(snapshot.parquet_path, dest_parquet)
    if snapshot.metadata_path.resolve() != dest_metadata.resolve():
        _copy_atomic(snapshot.metadata_path, dest_metadata)

    manifest_path = output_dir / "manifest.json"
    local_manifest = load_manifest(manifest_path)
    updated_local_manifest = update_manifest(local_manifest, snapshot)

    card_path = output_dir / "README.md"
    card_path.write_text(
        render_dataset_card(hf_repo_id=hf_repo_id, manifest=updated_local_manifest),
        encoding="utf-8",
    )

    if updated_local_manifest["latest_record_date"] == snapshot.record_date:
        latest_dir = output_dir / "latest"
        _copy_atomic(dest_parquet, latest_dir / "inspections.parquet")

    # Save manifest.json last so a failed README or latest/ write leaves the date retryable.
    save_manifest(updated_local_manifest, manifest_path)

    return dest_parquet, dest_metadata
