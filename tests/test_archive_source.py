"""Pinned source tables: the contract's own objects, and refusals as publication errors.

The provider commands of data-platform-connectors resolve pins through an installed resolver; the
lab's entry point installs ``resolve_pinned_source``, so a catalogue refusal reaches them as a
``PublicationError`` with the catalogue's message and exit status 4.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest
from data_platform_connectors import parquet as parquet_rows
from data_platform_connectors.cli import support
from data_platform_connectors.cli.google_runtime import run
from data_platform_connectors.cli.tidb import main as tidb_main
from data_platform_core import tables

from data_platform_lakehouse.archive import source
from data_platform_lakehouse.archive.catalogue import ResearchDataError

CATALOG = "c" * 64
PARQUET = "0" * 64


@pytest.fixture
def installed_resolver() -> Iterator[None]:
    """Install this package's resolver, as the lab's entry point does, for one test."""
    previous = support.install_source_resolver(source.resolve_pinned_source)
    try:
        yield
    finally:
        support.install_source_resolver(previous)


def test_old_import_paths_name_the_same_objects() -> None:
    for name in ("PublicationError", "Row", "SourceTable", "canonical_sha256", "canonical_value"):
        assert getattr(source, name) is getattr(tables, name)
    assert source.read_parquet_rows is parquet_rows.read_parquet_rows


def test_a_catalogue_refusal_becomes_a_publication_error(tmp_path: Path) -> None:
    with pytest.raises(tables.PublicationError, match=r"^Expected a complete SHA-256\.$") as error:
        source.resolve_pinned_source(
            "gdp-resilience.sector_year", "latest", PARQUET, backend="cache", cache_root=tmp_path
        )
    assert isinstance(error.value.__cause__, ResearchDataError)


def test_a_refused_pin_keeps_its_message_and_exit_code(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], installed_resolver: None
) -> None:
    argv = ["publish", "--dataset", "gdp-resilience.sector_year", "--catalog", "latest"]
    argv += ["--parquet", PARQUET, "--cache-root", str(tmp_path)]
    with pytest.raises(SystemExit) as exit_info:
        tidb_main(argv, environ={})
    assert exit_info.value.code == 4
    report = json.loads(capsys.readouterr().out)
    assert report == {"status": "failed", "error": "Expected a complete SHA-256."}


def test_google_commands_reject_a_refused_pin(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Not exit 2: a ResearchDataError is a ValueError, which Google commands map to 2."""

    def body() -> None:
        source.resolve_pinned_source(
            "gdp-resilience.sector_year", CATALOG, "latest", backend="cache", cache_root=tmp_path
        )

    with pytest.raises(SystemExit) as exit_info:
        run(body, [])
    assert exit_info.value.code == 4
    assert json.loads(capsys.readouterr().out)["error"] == "Expected a complete SHA-256."
