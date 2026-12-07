"""Query results to verified Parquet: the "query results -> verified Parquet" data path.

The result of one ``SELECT`` (under any policy) is written to a temporary file next to the
target, read back, and compared with the result in memory: same schema and the same
canonical content SHA-256. Only then is the file renamed into place, so a reader never sees
a partial or unverified file. An existing file is never overwritten.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Any

from data_platform_connectors.analytical.engine import AnalyticalEngine
from data_platform_core.tables import PublicationError, canonical_sha256


class ExportError(PublicationError):
    """The Parquet file could not be written or did not verify.

    A :class:`PublicationError`, so a caller that reports refused publications (the
    MotherDuck CLI's ``query --parquet-out``) reports it without importing this module.
    """


@dataclass(frozen=True, slots=True)
class ParquetExport:
    path: Path
    rows: int
    columns: tuple[str, ...]
    file_sha256: str
    content_sha256: str

    def describe(self) -> dict[str, object]:
        return {
            "path": str(self.path),
            "rows": self.rows,
            "columns": list(self.columns),
            "file_sha256": self.file_sha256,
            "content_sha256": self.content_sha256,
            "verified": True,
        }


def _content(table: Any) -> tuple[tuple[str, ...], str]:
    columns = tuple(table.column_names)
    if len(set(columns)) != len(columns):
        raise ExportError("Result columns must have distinct names.")
    rows = [tuple(row[name] for name in columns) for row in table.to_pylist()]
    return columns, canonical_sha256(columns, rows)


def export_parquet(
    engine: AnalyticalEngine, sql: str, parameters: Sequence[object], path: Path
) -> ParquetExport:
    """Write one ``SELECT`` result to ``path`` as Parquet, verified by reading it back."""
    if path.exists():
        raise ExportError("The Parquet target already exists; it is never overwritten.")
    parquet = import_module("pyarrow.parquet")
    table = engine.arrow(sql, parameters)
    columns, expected = _content(table)
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.partial")
    try:
        parquet.write_table(table, partial)
        reread = parquet.read_table(partial)
        if not reread.schema.equals(table.schema) or _content(reread)[1] != expected:
            raise ExportError("The Parquet file read back differs from the query result.")
        digest = hashlib.sha256(partial.read_bytes()).hexdigest()
        partial.replace(path)
    except OSError:
        raise ExportError("The Parquet file could not be written.") from None
    finally:
        partial.unlink(missing_ok=True)
    return ParquetExport(path, table.num_rows, columns, digest, expected)
