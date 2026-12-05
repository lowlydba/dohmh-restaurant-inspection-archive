"""Download NYC Open Data CSV snapshots and Socrata view metadata."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dohmh_archive import __version__
from dohmh_archive.schema import CSV_DOWNLOAD_URL, METADATA_URL

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT_SECONDS = 120
DEFAULT_MAX_RETRIES = 3
DEFAULT_CHUNK_SIZE = 1024 * 1024
USER_AGENT = f"dohmh-restaurant-inspection-archive/{__version__}"


@dataclass(frozen=True)
class DownloadResult:
    csv_path: Path
    csv_sha256: str
    csv_bytes: int
    fetched_at: str
    source_metadata: dict[str, Any]
    csv_url: str
    metadata_url: str


def _urlopen_with_retry(
    url: str,
    *,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_seconds: float = 2.0,
) -> Any:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            return urllib.request.urlopen(request, timeout=timeout)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            if attempt == max_retries:
                break
            sleep_for = backoff_seconds * (2 ** (attempt - 1))
            logger.warning(
                "Request to %s failed (attempt %d/%d): %s; retrying in %.1fs",
                url,
                attempt,
                max_retries,
                exc,
                sleep_for,
            )
            time.sleep(sleep_for)
    raise RuntimeError(f"Failed to fetch {url} after {max_retries} attempts") from last_error


def fetch_source_metadata(
    metadata_url: str = METADATA_URL,
    *,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> dict[str, Any]:
    with _urlopen_with_retry(metadata_url, timeout=timeout, max_retries=max_retries) as response:
        raw_meta = json.load(response)

    return {
        "id": raw_meta.get("id"),
        "name": raw_meta.get("name"),
        "attribution": raw_meta.get("attribution"),
        "rowsUpdatedAt": raw_meta.get("rowsUpdatedAt"),
        "viewLastModified": raw_meta.get("viewLastModified"),
        "createdAt": raw_meta.get("createdAt"),
        "publicationDate": raw_meta.get("publicationDate"),
        "columnCount": len(raw_meta.get("columns", [])),
    }


def download_csv(
    destination: Path,
    csv_url: str = CSV_DOWNLOAD_URL,
    *,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> tuple[str, int]:
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = destination.with_suffix(destination.suffix + ".part")

    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        hasher = hashlib.sha256()
        total_bytes = 0
        try:
            with _urlopen_with_retry(csv_url, timeout=timeout, max_retries=1) as response:
                with tmp_path.open("wb") as out:
                    while True:
                        chunk = response.read(DEFAULT_CHUNK_SIZE)
                        if not chunk:
                            break
                        out.write(chunk)
                        hasher.update(chunk)
                        total_bytes += len(chunk)
            tmp_path.replace(destination)
            return hasher.hexdigest(), total_bytes
        except (urllib.error.URLError, TimeoutError, OSError, RuntimeError) as exc:
            last_error = exc
            if tmp_path.exists():
                tmp_path.unlink()
            if attempt == max_retries:
                break
            sleep_for = 2.0 * (2 ** (attempt - 1))
            logger.warning(
                "CSV download failed (attempt %d/%d): %s; retrying in %.1fs",
                attempt,
                max_retries,
                exc,
                sleep_for,
            )
            time.sleep(sleep_for)
    raise RuntimeError(f"Failed to download CSV from {csv_url}") from last_error


def sha256_file(path: Path) -> tuple[str, int]:
    hasher = hashlib.sha256()
    total_bytes = 0
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(DEFAULT_CHUNK_SIZE)
            if not chunk:
                break
            hasher.update(chunk)
            total_bytes += len(chunk)
    return hasher.hexdigest(), total_bytes


def fetch_snapshot(
    work_dir: Path,
    *,
    csv_url: str = CSV_DOWNLOAD_URL,
    metadata_url: str = METADATA_URL,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
) -> DownloadResult:
    fetched_at = dt.datetime.now(dt.UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    source_metadata = fetch_source_metadata(metadata_url, timeout=timeout, max_retries=max_retries)
    csv_path = work_dir / "source.csv"
    csv_sha256, csv_bytes = download_csv(
        csv_path, csv_url=csv_url, timeout=timeout, max_retries=max_retries
    )
    return DownloadResult(
        csv_path=csv_path,
        csv_sha256=csv_sha256,
        csv_bytes=csv_bytes,
        fetched_at=fetched_at,
        source_metadata=source_metadata,
        csv_url=csv_url,
        metadata_url=metadata_url,
    )
