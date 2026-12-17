"""Tests for CSV download integrity and retry handling."""

from __future__ import annotations

import http.client
import io
from pathlib import Path
from typing import Any, override

import pytest

from dohmh_archive import fetch
from dohmh_archive.schema import CSV_DOWNLOAD_URL


class _FakeResponse:
    def __init__(self, payload: bytes, headers: dict[str, str]) -> None:
        self._stream = io.BytesIO(payload)
        self.headers = headers

    def read(self, size: int = -1) -> bytes:
        return self._stream.read(size)

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *args: object) -> None:
        return None


def test_csv_download_url_uses_socrata_v3_export() -> None:
    assert (
        CSV_DOWNLOAD_URL
        == "https://data.cityofnewyork.us/api/v3/views/43nn-pn8j/export.csv"
    )
    assert "/api/views/" not in CSV_DOWNLOAD_URL
    assert "/rows.csv" not in CSV_DOWNLOAD_URL


def test_download_csv_retries_truncated_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    full_body = b"CAMIS,DBA\n1,JOES\n"
    responses = iter(
        [
            _FakeResponse(full_body[:6], {"Content-Length": str(len(full_body))}),
            _FakeResponse(full_body, {"Content-Length": str(len(full_body))}),
        ]
    )

    def _fake_urlopen(url: str, **kwargs: Any) -> _FakeResponse:
        return next(responses)

    monkeypatch.setattr(fetch, "_urlopen_with_retry", _fake_urlopen)
    monkeypatch.setattr(fetch.time, "sleep", lambda _s: None)

    dest = tmp_path / "source.csv"
    digest, total_bytes = fetch.download_csv(dest, csv_url="https://example.test/rows.csv")

    assert total_bytes == len(full_body)
    assert dest.read_bytes() == full_body
    assert len(digest) == 64


def test_download_csv_retries_incomplete_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    full_body = b"CAMIS,DBA\n1,JOES\n"

    class _DroppedResponse(_FakeResponse):
        @override
        def read(self, size: int = -1) -> bytes:
            raise http.client.IncompleteRead(b"CAMIS", 100)

    responses = iter([_DroppedResponse(b"", {}), _FakeResponse(full_body, {})])
    monkeypatch.setattr(fetch, "_urlopen_with_retry", lambda url, **kwargs: next(responses))
    monkeypatch.setattr(fetch.time, "sleep", lambda _s: None)

    dest = tmp_path / "source.csv"
    _, total_bytes = fetch.download_csv(dest, csv_url="https://example.test/rows.csv")

    assert total_bytes == len(full_body)
    assert dest.read_bytes() == full_body
    assert not dest.with_suffix(".csv.part").exists()


def test_fetch_source_row_count_parses_soda_response(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        fetch,
        "_urlopen_with_retry",
        lambda url, **kwargs: _FakeResponse(b'[{"count":"297028"}]', {}),
    )
    assert fetch.fetch_source_row_count("https://example.test/count") == 297028


def test_fetch_source_row_count_rejects_bad_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        fetch, "_urlopen_with_retry", lambda url, **kwargs: _FakeResponse(b"[]", {})
    )
    with pytest.raises(ValueError, match="Unexpected row count"):
        fetch.fetch_source_row_count("https://example.test/count")


def test_download_csv_fails_if_always_truncated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _fake_urlopen(url: str, **kwargs: Any) -> _FakeResponse:
        return _FakeResponse(b"short", {"Content-Length": "100"})

    monkeypatch.setattr(fetch, "_urlopen_with_retry", _fake_urlopen)
    monkeypatch.setattr(fetch.time, "sleep", lambda _s: None)

    dest = tmp_path / "source.csv"
    with pytest.raises(RuntimeError, match="Failed to download CSV"):
        fetch.download_csv(dest, csv_url="https://example.test/rows.csv", max_retries=2)

    assert not dest.exists()
    assert not dest.with_suffix(".csv.part").exists()
