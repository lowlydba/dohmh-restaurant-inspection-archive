"""Render the Hugging Face Dataset Card README.md from the bundled template."""

from __future__ import annotations

from importlib import resources
from string import Template
from typing import Any

from dohmh_archive.schema import DATASET_ID, DATASET_NAME

_TEMPLATE_NAME = "dataset_card.md.tmpl"


def _load_template() -> Template:
    template_text = (
        resources.files("dohmh_archive.templates")
        .joinpath(_TEMPLATE_NAME)
        .read_text(encoding="utf-8")
    )
    return Template(template_text)


def render_dataset_card(
    *,
    hf_repo_id: str,
    manifest: dict[str, Any],
    source_repo_url: str = "https://github.com/lowlydba/dohmh-restaurant-inspection-archive",
) -> str:
    """Render the Hugging Face Dataset Card markdown for the given manifest state.

    Args:
        hf_repo_id: Hugging Face dataset repo ID, such as ``user/dataset``.
        manifest: Manifest used to fill in the latest date and row statistics.
        source_repo_url: URL of the source code repository linked from the card.

    Returns:
        The rendered ``README.md`` text.

    Raises:
        KeyError: If the bundled template references a placeholder that is not supplied.

    Examples:
        >>> from dohmh_archive.dataset_card import render_dataset_card
        >>> from dohmh_archive.manifest import empty_manifest
        >>> card = render_dataset_card(hf_repo_id="user/dataset", manifest=empty_manifest())
        >>> "No snapshots have been published yet." in card
        True
    """
    latest_date = manifest.get("latest_record_date") or "pending"
    snapshots = manifest.get("snapshots", [])
    snapshot_count = len(snapshots)
    latest_entry = snapshots[-1] if snapshots else None

    if latest_entry is not None:
        latest_stats = (
            f"The latest snapshot (`{latest_date}`) contains "
            f"{latest_entry['row_count']:,} rows across "
            f"{latest_entry['distinct_camis']:,} distinct `camis` identifiers."
        )
    else:
        latest_stats = "No snapshots have been published yet."

    latest_fetched_at = latest_entry.get("fetched_at") if latest_entry else None
    version_line = (
        f"Latest `record_date` `{latest_date}`, retrieved `{latest_fetched_at}` UTC."
        if latest_entry is not None and latest_fetched_at
        else "No snapshots published yet."
    )

    return _load_template().substitute(
        dataset_id=DATASET_ID,
        dataset_name=DATASET_NAME,
        source_repo_url=source_repo_url,
        hf_repo_id=hf_repo_id,
        latest_date=latest_date,
        snapshot_count=snapshot_count,
        latest_stats=latest_stats,
        version_line=version_line,
    )
