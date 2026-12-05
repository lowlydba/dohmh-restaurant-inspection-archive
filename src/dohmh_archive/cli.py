"""Command-line interface for building, inspecting, and publishing DOHMH snapshots."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from huggingface_hub import HfApi

from dohmh_archive import __version__
from dohmh_archive.fetch import fetch_snapshot, fetch_source_metadata, fetch_source_row_count
from dohmh_archive.manifest import (
    evaluate_publish_decision,
    load_manifest,
    source_unchanged_reason,
)
from dohmh_archive.publish import (
    download_hf_snapshot,
    fetch_hf_manifest,
    mirror_to_source_coop,
    publish_to_huggingface,
    stage_local_archive,
)
from dohmh_archive.schema import CSV_DOWNLOAD_URL, METADATA_URL, ROW_COUNT_URL
from dohmh_archive.transform import (
    DEFAULT_MAX_ROWS,
    DEFAULT_MIN_DISTINCT_CAMIS,
    DEFAULT_MIN_ROWS,
    SnapshotBuildResult,
    ValidationConfig,
    ValidationError,
    build_snapshot,
    load_snapshot_result,
)

logger = logging.getLogger("dohmh_archive")

# Wayback captures include a 198,654-row export, below the live-pull minimum.
BACKFILL_MIN_ROWS = 150_000


_NOISY_THIRD_PARTY_LOGGERS = (
    "httpx",
    "httpx2",
    "httpcore",
    "httpcore2",
    "urllib3",
)


def _configure_logging(*, verbose: bool, quiet: bool) -> None:
    if quiet:
        level = logging.WARNING
    elif verbose:
        level = logging.DEBUG
    else:
        level = logging.INFO

    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
        force=True,
    )
    if not verbose:
        for name in _NOISY_THIRD_PARTY_LOGGERS:
            logging.getLogger(name).setLevel(logging.WARNING)


def _add_validation_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--min-rows",
        type=int,
        default=DEFAULT_MIN_ROWS,
        help=f"Minimum acceptable row count (default: {DEFAULT_MIN_ROWS}).",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        default=DEFAULT_MAX_ROWS,
        help=f"Maximum acceptable row count (default: {DEFAULT_MAX_ROWS}).",
    )
    parser.add_argument(
        "--min-distinct-camis",
        type=int,
        default=DEFAULT_MIN_DISTINCT_CAMIS,
        help=f"Minimum distinct camis count (default: {DEFAULT_MIN_DISTINCT_CAMIS}).",
    )
    parser.add_argument(
        "--compression-level",
        type=int,
        default=3,
        help="Zstd compression level for Parquet output (default: 3).",
    )


def _add_source_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--csv-url",
        default=CSV_DOWNLOAD_URL,
        help="Override Socrata CSV download URL.",
    )
    parser.add_argument(
        "--metadata-url",
        default=METADATA_URL,
        help="Override Socrata view metadata JSON URL.",
    )
    parser.add_argument(
        "--row-count-url",
        default=ROW_COUNT_URL,
        help="Override SODA count(*) URL used by --skip-if-unchanged.",
    )


def _add_publish_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--hf-repo-id",
        default=os.environ.get("HF_REPO_ID"),
        help="Target Hugging Face dataset repository ID (default: HF_REPO_ID env var).",
    )
    parser.add_argument(
        "--hf-token",
        default=None,
        help=(
            "Explicit Hugging Face write token (default: resolved via HF_OIDC_RESOURCE "
            "or HF_TOKEN env var)."
        ),
    )
    parser.add_argument(
        "--source-coop-s3-uri",
        default=os.environ.get("SOURCE_COOP_S3_URI"),
        help=(
            "Optional Source Cooperative S3 destination URI "
            "(e.g. s3://bucket/prefix; default: SOURCE_COOP_S3_URI env var)."
        ),
    )
    parser.add_argument(
        "--source-coop-endpoint-url",
        default=os.environ.get("SOURCE_COOP_ENDPOINT_URL"),
        help="Optional S3-compatible endpoint URL for Source Cooperative.",
    )
    parser.add_argument(
        "--source-coop-region",
        default=os.environ.get("SOURCE_COOP_REGION") or os.environ.get("AWS_REGION"),
        help="Optional AWS region for Source Cooperative S3 uploads.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and stage locally without uploading to remote hosts.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Publish even if record_date already exists in manifest.json.",
    )


def _validation_from_args(args: argparse.Namespace) -> ValidationConfig:
    return ValidationConfig(
        min_rows=args.min_rows,
        max_rows=args.max_rows,
        min_distinct_camis=args.min_distinct_camis,
    )


def _try_load_preserved_snapshot(snapshot_dir: Path) -> SnapshotBuildResult | None:
    if (snapshot_dir / "inspections.parquet").exists() and (
        snapshot_dir / "metadata.json"
    ).exists():
        return load_snapshot_result(snapshot_dir)
    return None


def _emit_output(payload: dict[str, Any], *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2))
        return
    for key, value in payload.items():
        print(f"{key}: {value}")


def _cmd_fetch(args: argparse.Namespace) -> int:
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    result = fetch_snapshot(
        output_dir,
        csv_url=args.csv_url,
        metadata_url=args.metadata_url,
    )
    meta_file = output_dir / "source-metadata.json"
    meta_file.write_text(json.dumps(result.source_metadata, indent=2) + "\n", encoding="utf-8")

    _emit_output(
        {
            "csv_path": str(result.csv_path),
            "metadata_path": str(meta_file),
            "csv_bytes": result.csv_bytes,
            "csv_sha256": result.csv_sha256,
            "fetched_at": result.fetched_at,
            "rows_updated_at": result.source_metadata.get("rowsUpdatedAt"),
        },
        as_json=args.json,
    )
    return 0


def _build_from_csv_or_fetch(
    *,
    csv_arg: str | None,
    stage_dir: Path,
    raw_dir: Path | None,
    csv_url: str,
    metadata_url: str,
    validation: ValidationConfig,
    compression_level: int,
) -> SnapshotBuildResult:
    if csv_arg is not None:
        csv_path = Path(csv_arg)
        return build_snapshot(
            csv_path,
            stage_dir,
            csv_url=csv_url,
            metadata_url=metadata_url,
            validation=validation,
            compression_level=compression_level,
        )

    if raw_dir is not None:
        download = fetch_snapshot(raw_dir, csv_url=csv_url, metadata_url=metadata_url)
        return build_snapshot(
            download.csv_path,
            stage_dir,
            csv_sha256=download.csv_sha256,
            csv_bytes=download.csv_bytes,
            fetched_at=download.fetched_at,
            source_metadata=download.source_metadata,
            csv_url=download.csv_url,
            metadata_url=download.metadata_url,
            validation=validation,
            compression_level=compression_level,
        )

    with tempfile.TemporaryDirectory(prefix="dohmh-fetch-") as tmp:
        download = fetch_snapshot(Path(tmp), csv_url=csv_url, metadata_url=metadata_url)
        return build_snapshot(
            download.csv_path,
            stage_dir,
            csv_sha256=download.csv_sha256,
            csv_bytes=download.csv_bytes,
            fetched_at=download.fetched_at,
            source_metadata=download.source_metadata,
            csv_url=download.csv_url,
            metadata_url=download.metadata_url,
            validation=validation,
            compression_level=compression_level,
        )


def _cmd_snapshot(args: argparse.Namespace) -> int:
    output_dir = Path(args.output_dir)
    raw_dir = output_dir / "raw" if args.keep_csv else None

    with tempfile.TemporaryDirectory(prefix="dohmh-stage-") as stage_tmp:
        snapshot = _build_from_csv_or_fetch(
            csv_arg=args.csv,
            stage_dir=Path(stage_tmp),
            raw_dir=raw_dir,
            csv_url=args.csv_url,
            metadata_url=args.metadata_url,
            validation=_validation_from_args(args),
            compression_level=args.compression_level,
        )

        local_manifest_path = output_dir / "manifest.json"
        current_manifest = load_manifest(local_manifest_path)
        decision = evaluate_publish_decision(
            current_manifest,
            record_date=snapshot.record_date,
            csv_sha256=snapshot.csv_sha256,
            force=args.force,
        )

        dest_dir = output_dir / "snapshots" / f"record_date={snapshot.record_date}"
        if decision.should_publish:
            reported_parquet, reported_metadata = stage_local_archive(
                snapshot=snapshot,
                output_dir=output_dir,
                hf_repo_id=args.hf_repo_id or "lowlydba/dohmh-restaurant-inspection-archive",
            )
            reported_stats = snapshot
        else:
            preserved = _try_load_preserved_snapshot(dest_dir)
            if preserved is not None:
                reported_parquet = preserved.parquet_path
                reported_metadata = preserved.metadata_path
                reported_stats = preserved
            else:
                reported_parquet = None
                reported_metadata = None
                reported_stats = snapshot

    _emit_output(
        {
            "record_date": reported_stats.record_date,
            "row_count": reported_stats.row_count,
            "distinct_camis": reported_stats.distinct_camis,
            "parquet_path": str(reported_parquet) if reported_parquet is not None else None,
            "parquet_bytes": reported_stats.parquet_bytes,
            "parquet_sha256": reported_stats.parquet_sha256,
            "metadata_path": str(reported_metadata) if reported_metadata is not None else None,
            "manifest_updated": decision.should_publish,
            "decision_reason": decision.reason,
        },
        as_json=args.json,
    )
    return 0


def _publish_snapshot(
    snapshot: SnapshotBuildResult,
    *,
    output_dir: Path | None,
    hf_repo_id: str | None,
    hf_token: str | None,
    source_coop_s3_uri: str | None,
    source_coop_endpoint_url: str | None,
    source_coop_region: str | None,
    dry_run: bool,
    force: bool,
) -> dict[str, Any]:
    hf_repo = hf_repo_id if hf_repo_id is not None and hf_repo_id != "" else None
    s3_uri = (
        source_coop_s3_uri if source_coop_s3_uri is not None and source_coop_s3_uri != "" else None
    )

    if hf_repo is None and not dry_run:
        raise ValueError(
            "A Hugging Face dataset repo ID is required (--hf-repo-id or HF_REPO_ID) "
            "unless --dry-run is set."
        )

    effective_hf_repo = hf_repo or "lowlydba/dohmh-restaurant-inspection-archive"
    hf_published = False
    commit_url: str | None = None
    hf_head_sha: str | None = None
    mirrored_keys: tuple[str, ...] = ()

    if hf_repo is not None:
        hf_result = publish_to_huggingface(
            snapshot=snapshot,
            repo_id=hf_repo,
            token=hf_token,
            force=force,
            dry_run=dry_run,
        )
        hf_published = hf_result.published
        commit_url = hf_result.commit_url
        hf_head_sha = hf_result.head_sha
        decision = hf_result.decision
    else:
        local_manifest = (
            load_manifest(output_dir / "manifest.json") if output_dir is not None else None
        )
        base_manifest = local_manifest or load_manifest(
            snapshot.parquet_path.parent.parent.parent / "manifest.json"
        )
        decision = evaluate_publish_decision(
            base_manifest,
            record_date=snapshot.record_date,
            csv_sha256=snapshot.csv_sha256,
            force=force,
        )

    reported_stats = snapshot
    reported_parquet: Path | None = snapshot.parquet_path
    if output_dir is not None:
        dest_dir = output_dir / "snapshots" / f"record_date={snapshot.record_date}"
        if decision.should_publish:
            reported_parquet, _ = stage_local_archive(
                snapshot=snapshot,
                output_dir=output_dir,
                hf_repo_id=effective_hf_repo,
            )
        else:
            preserved = _try_load_preserved_snapshot(dest_dir)
            if preserved is not None:
                reported_parquet = preserved.parquet_path
                reported_stats = preserved
            else:
                reported_parquet = None

    mirror_eligible = decision.should_publish or decision.already_archived_identical
    if s3_uri is not None and mirror_eligible:
        if decision.already_archived_identical and hf_repo is not None and not dry_run:
            # Repair from the accepted HF artifacts so mirror bytes and checksums match HF.
            with tempfile.TemporaryDirectory(prefix="dohmh-hf-repair-") as repair_tmp:
                accepted_snapshot = download_hf_snapshot(
                    repo_id=hf_repo,
                    record_date=snapshot.record_date,
                    destination_dir=Path(repair_tmp),
                    revision=hf_head_sha,
                    token=hf_token,
                )
                mirrored_keys = mirror_to_source_coop(
                    snapshot=accepted_snapshot,
                    s3_uri=s3_uri,
                    hf_repo_id=effective_hf_repo,
                    endpoint_url=source_coop_endpoint_url,
                    region_name=source_coop_region,
                    dry_run=dry_run,
                    force=force,
                )
        else:
            mirrored_keys = mirror_to_source_coop(
                snapshot=snapshot,
                s3_uri=s3_uri,
                hf_repo_id=effective_hf_repo,
                endpoint_url=source_coop_endpoint_url,
                region_name=source_coop_region,
                dry_run=dry_run,
                force=force,
            )

    return {
        "record_date": reported_stats.record_date,
        "row_count": reported_stats.row_count,
        "distinct_camis": reported_stats.distinct_camis,
        "parquet_path": str(reported_parquet) if reported_parquet is not None else None,
        "parquet_bytes": reported_stats.parquet_bytes,
        "parquet_sha256": reported_stats.parquet_sha256,
        "should_publish": decision.should_publish,
        "decision_reason": decision.reason,
        "dry_run": dry_run,
        "hf_repo_id": hf_repo,
        "hf_published": hf_published,
        "hf_commit_url": commit_url,
        "source_coop_s3_uri": s3_uri,
        "source_coop_mirrored_keys": list(mirrored_keys),
    }


def _cmd_publish(args: argparse.Namespace) -> int:
    snapshot_dir = Path(args.snapshot_dir)
    snapshot = load_snapshot_result(snapshot_dir)
    summary = _publish_snapshot(
        snapshot,
        output_dir=None,
        hf_repo_id=args.hf_repo_id,
        hf_token=args.hf_token,
        source_coop_s3_uri=args.source_coop_s3_uri,
        source_coop_endpoint_url=args.source_coop_endpoint_url,
        source_coop_region=args.source_coop_region,
        dry_run=args.dry_run,
        force=args.force,
    )
    _emit_output(summary, as_json=args.json)
    return 0


def _check_source_unchanged(args: argparse.Namespace, output_dir: Path) -> dict[str, Any] | None:
    """Return a skip summary when live metadata and row count match the latest snapshot."""
    hf_repo = args.hf_repo_id or None
    if hf_repo is not None:
        manifest = fetch_hf_manifest(HfApi(token=args.hf_token), hf_repo)
    else:
        manifest = load_manifest(output_dir / "manifest.json")

    if args.source_coop_s3_uri:
        logger.info("Source Cooperative mirror configured; downloading CSV to allow mirror repair")
        return None

    try:
        source_metadata = fetch_source_metadata(args.metadata_url)
        row_count = fetch_source_row_count(args.row_count_url)
    except Exception as exc:
        logger.warning("Source change check failed (%s); downloading CSV", exc)
        return None
    reason = source_unchanged_reason(
        manifest,
        rows_updated_at=source_metadata.get("rowsUpdatedAt"),
        row_count=row_count,
    )
    if reason is None:
        logger.info(
            "Source changed or unverifiable (rowsUpdatedAt=%s, rows=%d); downloading CSV",
            source_metadata.get("rowsUpdatedAt"),
            row_count,
        )
        return None

    logger.info("Skipping CSV download: %s", reason)
    latest = manifest["snapshots"][-1]
    return {
        "record_date": latest.get("record_date"),
        "row_count": latest.get("row_count"),
        "distinct_camis": latest.get("distinct_camis"),
        "parquet_path": None,
        "parquet_bytes": latest.get("parquet_bytes"),
        "parquet_sha256": latest.get("parquet_sha256"),
        "should_publish": False,
        "decision_reason": reason,
        "dry_run": args.dry_run,
        "hf_repo_id": hf_repo,
        "hf_published": False,
        "hf_commit_url": None,
        "source_coop_s3_uri": args.source_coop_s3_uri or None,
        "source_coop_mirrored_keys": [],
    }


def _cmd_run(args: argparse.Namespace) -> int:
    output_dir = Path(args.output_dir)
    raw_dir = output_dir / "raw" if args.keep_csv else None

    if args.skip_if_unchanged and args.csv is None and not args.force:
        if not args.hf_repo_id and not args.dry_run:
            raise ValueError(
                "A Hugging Face dataset repo ID is required (--hf-repo-id or HF_REPO_ID) "
                "unless --dry-run is set."
            )
        skipped = _check_source_unchanged(args, output_dir)
        if skipped is not None:
            _emit_output(skipped, as_json=args.json)
            return 0

    with tempfile.TemporaryDirectory(prefix="dohmh-stage-") as stage_tmp:
        snapshot = _build_from_csv_or_fetch(
            csv_arg=args.csv,
            stage_dir=Path(stage_tmp),
            raw_dir=raw_dir,
            csv_url=args.csv_url,
            metadata_url=args.metadata_url,
            validation=_validation_from_args(args),
            compression_level=args.compression_level,
        )
        summary = _publish_snapshot(
            snapshot,
            output_dir=output_dir,
            hf_repo_id=args.hf_repo_id,
            hf_token=args.hf_token,
            source_coop_s3_uri=args.source_coop_s3_uri,
            source_coop_endpoint_url=args.source_coop_endpoint_url,
            source_coop_region=args.source_coop_region,
            dry_run=args.dry_run,
            force=args.force,
        )
    _emit_output(summary, as_json=args.json)
    return 0


def _cmd_inspect(args: argparse.Namespace) -> int:
    import pyarrow.parquet as pq

    target = Path(args.path)
    if target.is_dir():
        meta_path = target / "metadata.json"
        if meta_path.exists():
            metadata: dict[str, Any] = json.loads(meta_path.read_text(encoding="utf-8"))
            _emit_output(
                {
                    "record_date": metadata.get("record_date"),
                    "row_count": metadata.get("row_count"),
                    "distinct_camis": metadata.get("distinct_camis"),
                    "uninspected_sentinel_rows": metadata.get("uninspected_sentinel_rows"),
                    "zero_coordinate_rows": metadata.get("zero_coordinate_rows"),
                    "min_inspection_date": metadata.get("min_inspection_date"),
                    "max_inspection_date": metadata.get("max_inspection_date"),
                    "parquet_bytes": metadata.get("parquet", {}).get("bytes"),
                    "parquet_sha256": metadata.get("parquet", {}).get("sha256"),
                },
                as_json=args.json,
            )
            return 0
        target = target / "inspections.parquet"

    pf = pq.ParquetFile(target)
    schema = pf.schema_arrow
    _emit_output(
        {
            "path": str(target),
            "row_count": pf.metadata.num_rows,
            "row_groups": pf.metadata.num_row_groups,
            "column_count": len(schema.names),
            "columns": [f"{field.name}:{field.type}" for field in schema],
        },
        as_json=args.json,
    )
    return 0


def _cmd_backfill(args: argparse.Namespace) -> int:
    from dohmh_archive.backfill import run_backfill

    only = set(args.only) if args.only else None
    items = []
    for item in run_backfill(
        Path(args.manifest),
        archive_dir=Path(args.archive_dir) if args.archive_dir else None,
        work_dir=Path(args.output_dir) if args.output_dir else None,
        hf_repo_id=args.hf_repo_id or None,
        hf_token=args.hf_token,
        dry_run=args.dry_run,
        force=args.force,
        only=only,
        validation=_validation_from_args(args),
        compression_level=args.compression_level,
    ):
        logger.info(
            "Backfill %s (capture %s): %s", item.record_date, item.capture.timestamp, item.reason
        )
        items.append(
            {
                "record_date": item.record_date,
                "wayback_timestamp": item.capture.timestamp,
                "published": item.published,
                "reason": item.reason,
                "commit_url": item.commit_url,
                "failed": item.failed,
            }
        )
    _emit_output({"dry_run": args.dry_run, "captures": items}, as_json=args.json)
    return 1 if any(entry["failed"] for entry in items) else 0


def build_parser() -> argparse.ArgumentParser:
    """Construct the top-level ``dohmh-archive`` argument parser and subcommands.

    Returns:
        The configured parser. Each subcommand sets a ``handler`` default used by ``main``.

    Examples:
        >>> from dohmh_archive.cli import build_parser
        >>> parser = build_parser()
        >>> parser.prog
        'dohmh-archive'
    """
    parser = argparse.ArgumentParser(
        prog="dohmh-archive",
        description="Build, validate, inspect, and publish NYC DOHMH inspection Parquet archives.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    verbosity_group = parser.add_mutually_exclusive_group()
    verbosity_group.add_argument(
        "-v", "--verbose", action="store_true", help="Enable debug logging."
    )
    verbosity_group.add_argument(
        "-q", "--quiet", action="store_true", help="Suppress progress logs (warnings/errors only)."
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    run_parser = subparsers.add_parser(
        "run",
        help="Fetch, validate, convert to Parquet, and publish to configured targets.",
    )
    run_parser.add_argument(
        "--output-dir",
        default="out",
        help="Directory for staged snapshot artifacts (default: out).",
    )
    run_parser.add_argument(
        "--csv",
        default=None,
        help="Use an existing local CSV instead of downloading from NYC Open Data.",
    )
    run_parser.add_argument(
        "--keep-csv",
        action="store_true",
        help="Keep the downloaded raw CSV under <output-dir>/raw/.",
    )
    run_parser.add_argument(
        "--skip-if-unchanged",
        action="store_true",
        help=(
            "Skip the CSV download when the live rowsUpdatedAt and row count match the "
            "latest archived snapshot. Ignored with --csv or --force."
        ),
    )
    run_parser.add_argument("--json", action="store_true", help="Output result summary as JSON.")
    _add_source_args(run_parser)
    _add_validation_args(run_parser)
    _add_publish_args(run_parser)
    run_parser.set_defaults(handler=_cmd_run)

    fetch_parser = subparsers.add_parser(
        "fetch",
        help="Download the latest raw CSV and Socrata view metadata locally.",
    )
    fetch_parser.add_argument(
        "--output-dir",
        default="data",
        help="Directory to write source.csv and source-metadata.json (default: data).",
    )
    fetch_parser.add_argument("--json", action="store_true", help="Output summary as JSON.")
    _add_source_args(fetch_parser)
    fetch_parser.set_defaults(handler=_cmd_fetch)

    snapshot_parser = subparsers.add_parser(
        "snapshot",
        help="Validate and convert a local or live CSV into a staged Parquet snapshot.",
    )
    snapshot_parser.add_argument(
        "--output-dir",
        default="out",
        help="Directory for staged snapshot artifacts (default: out).",
    )
    snapshot_parser.add_argument(
        "--csv",
        default=None,
        help="Use an existing local CSV instead of downloading from NYC Open Data.",
    )
    snapshot_parser.add_argument(
        "--keep-csv",
        action="store_true",
        help="Keep the downloaded raw CSV under <output-dir>/raw/.",
    )
    snapshot_parser.add_argument(
        "--hf-repo-id",
        default=os.environ.get("HF_REPO_ID"),
        help="Dataset repo ID referenced in generated README.md query examples.",
    )
    snapshot_parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite an existing record_date entry in local manifest.json.",
    )
    snapshot_parser.add_argument("--json", action="store_true", help="Output summary as JSON.")
    _add_source_args(snapshot_parser)
    _add_validation_args(snapshot_parser)
    snapshot_parser.set_defaults(handler=_cmd_snapshot)

    publish_parser = subparsers.add_parser(
        "publish",
        help="Publish a previously built snapshot directory to Hugging Face and/or S3 mirror.",
    )
    publish_parser.add_argument(
        "snapshot_dir",
        help="Path to a snapshot directory containing inspections.parquet and metadata.json.",
    )
    publish_parser.add_argument("--json", action="store_true", help="Output summary as JSON.")
    _add_publish_args(publish_parser)
    publish_parser.set_defaults(handler=_cmd_publish)

    inspect_parser = subparsers.add_parser(
        "inspect",
        help="Inspect a local snapshot directory or Parquet file.",
    )
    inspect_parser.add_argument("path", help="Snapshot directory or Parquet file path.")
    inspect_parser.add_argument("--json", action="store_true", help="Output summary as JSON.")
    inspect_parser.set_defaults(handler=_cmd_inspect)

    backfill_parser = subparsers.add_parser(
        "backfill",
        help="One-time backfill of archived Wayback Machine captures (never updates latest/).",
    )
    backfill_parser.add_argument(
        "manifest", help="Path to wayback_manifest.json describing the archived captures."
    )
    backfill_parser.add_argument(
        "--archive-dir",
        default=None,
        help="Directory holding the capture .csv.gz files (default: the manifest's directory).",
    )
    backfill_parser.add_argument(
        "--output-dir",
        default=None,
        help="Keep staged snapshots here (default: temporary directory, deleted after each run).",
    )
    backfill_parser.add_argument(
        "--only",
        action="append",
        help="Limit to a capture timestamp or YYYYMMDD prefix (repeatable).",
    )
    backfill_parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite record_dates that already exist in the remote manifest.",
    )
    backfill_parser.add_argument("--json", action="store_true", help="Output summary as JSON.")
    _add_validation_args(backfill_parser)
    backfill_parser.add_argument(
        "--hf-repo-id",
        default=None,
        help="Hugging Face dataset repo to publish to. HF_REPO_ID is ignored; build-only if unset.",
    )
    backfill_parser.add_argument(
        "--hf-token",
        default=None,
        help="Explicit Hugging Face write token (default: HF_OIDC_RESOURCE or HF_TOKEN).",
    )
    backfill_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and evaluate every capture without uploading to Hugging Face.",
    )
    backfill_parser.set_defaults(handler=_cmd_backfill, min_rows=BACKFILL_MIN_ROWS)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the ``dohmh-archive`` CLI entry point and return the process exit code.

    Args:
        argv: Command-line arguments without the program name. Defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success, or ``1`` if a validation, file, or value error occurs.
        Argument errors exit through ``argparse`` with status ``2``.
    """
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(verbose=args.verbose, quiet=args.quiet)
    try:
        return int(args.handler(args))
    except (ValidationError, FileNotFoundError, ValueError) as exc:
        logger.error("%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
