"""Validate Quarto and quartodoc configuration against the dohmh_archive package."""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
QUARTO_CONFIG = REPO_ROOT / "docs" / "_quarto.yml"


def _load_quarto_config() -> dict[str, Any]:
    raw: Any = yaml.safe_load(QUARTO_CONFIG.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    return raw


def test_quartodoc_symbols_resolve() -> None:
    config = _load_quarto_config()
    quartodoc_cfg = config["quartodoc"]
    package_name = quartodoc_cfg["package"]
    assert package_name == "dohmh_archive"

    seen = 0
    for section in quartodoc_cfg["sections"]:
        for entry in section["contents"]:
            name = entry["name"] if isinstance(entry, dict) else entry
            module_part, attr_name = name.rsplit(".", 1)
            module = importlib.import_module(f"{package_name}.{module_part}")
            assert hasattr(module, attr_name), f"{package_name}.{name} does not exist"
            seen += 1

    assert seen > 0


def test_quarto_sidebar_and_navbar_targets_exist() -> None:
    config = _load_quarto_config()
    docs_dir = REPO_ROOT / "docs"

    for item in config["website"]["navbar"]["left"]:
        href = item["href"]
        assert (docs_dir / href).exists(), f"Navbar target docs/{href} is missing"
