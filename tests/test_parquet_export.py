"""Query results to verified Parquet, on the local analytical engine of data-platform-connectors."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from data_platform_connectors.analytical.engine import AnalyticalEngine
from data_platform_connectors.cli import motherduck as motherduck_cli
from data_platform_core import tables

from data_platform_lakehouse.parquet import export as parquet_export
from data_platform_lakehouse.parquet.export import ExportError, export_parquet


def test_query_results_export_to_verified_parquet(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    pq = pytest.importorskip("pyarrow.parquet")
    target = tmp_path / "out" / "result.parquet"
    sql = "SELECT i, CAST(i AS DOUBLE) / 3 AS third, NULL::VARCHAR AS gap FROM range(?) t(i)"
    with AnalyticalEngine.local() as engine:
        export = export_parquet(engine, sql, (5,), target)
        assert (export.rows, export.columns) == (5, ("i", "third", "gap"))
        assert pq.read_table(target).num_rows == 5
        assert export.file_sha256 == hashlib.sha256(target.read_bytes()).hexdigest()
        assert [path.name for path in target.parent.iterdir()] == ["result.parquet"]
        with pytest.raises(ExportError, match="never overwritten"):
            export_parquet(engine, sql, (5,), target)


def test_an_export_failure_is_a_publication_error() -> None:
    assert issubclass(parquet_export.ExportError, tables.PublicationError)


def test_the_motherduck_command_installs_the_export() -> None:
    """The exporter ``query --parquet-out`` uses: connectors' protocol accepts this function."""
    exporter: motherduck_cli.ParquetExporter = export_parquet
    previous = motherduck_cli.install_parquet_exporter(exporter)
    assert motherduck_cli.install_parquet_exporter(previous) is export_parquet
