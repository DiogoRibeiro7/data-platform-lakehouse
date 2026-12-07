"""Byte-equality of the Parquet export and the pinned source with data-platform-lab.

``export_parquet`` writes one query result to a temporary ``.{name}.partial`` file beside the
target, reads it back, compares its schema and canonical content SHA-256 with the result in memory,
and only then renames it into place; ``ParquetExport.describe()`` reports both digests.
``source_from_catalog`` resolves exact catalogue and Parquet pins through the verified research
archive into a ``SourceTable`` named after the model definition, normalised, and
``resolve_pinned_source`` raises a catalogue's refusal as a ``PublicationError`` with the same
message. The reports, the temporary name, the order of the steps, the files each case leaves, every
message and the type of every error must not change when the lab starts importing these modules
from here: the lab's provider commands install both, and their output depends on them. Every
expected value below was computed by running the scenario code in this file against the lab's own
modules at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``, with DataExcept 1.2.0,
DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen
here. The two files are the same blobs at the lab's ``d8ad4d5``, which gave the same values.

The bytes of a Parquet file depend on the pyarrow version that writes it, and the Arrow types of a
query result on the DuckDB version: file digests and sizes are kept under the ``PARQUET`` key and
compared only under DuckDB 2.0.1 and pyarrow 26.0.1, the lock's versions. The content SHA-256 is a
hash of the logical rows and is compared with any version. All inputs are neutral examples, the
catalogue is the committed ``tests/fixtures/archive_v1``, the storage settings are fake values and
no settings file is read.
"""

from __future__ import annotations

import hashlib
import inspect
import json
from collections.abc import Callable, Iterator, Sequence
from contextlib import chdir, contextmanager
from dataclasses import fields
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors import parquet as parquet_rows
from data_platform_connectors.analytical import engine
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_core import tables

from data_platform_lakehouse.archive import source
from data_platform_lakehouse.parquet import export

SOURCE_COMMIT = "41d96ffee3c3b6e59334e2a74820c529ff53e0eb"
REPOSITORY = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"


# Scenario code. It was run against the lab's analytical/export.py and publishing/source.py, with
# the lab's analytical engine, research catalogue, Parquet row reader and table contract, at
# SOURCE_COMMIT to compute FROZEN, and the tests below run it, unchanged, against this package's
# modules, connectors' engine and Parquet reader, and core's table contract. ``subject`` names
# them and the fixture directory; ``work`` is an empty directory, shown as <work>. One group
# replaces the export's drivers with recording stand-ins (a ``pyarrow.parquet`` module, through
# the module global ``import_module``, a table and an engine) and two use the real ones; the
# source's catalogue, Parquet reader and storage roles are replaced through its module globals
# where a case needs an entry the archive would refuse, and recorded where they are real.

PARQUET = "with DuckDB 2.0.1 and pyarrow 26.0.1"
"""The key of the results that depend on the Parquet bytes pyarrow writes: digests and sizes."""
DIGEST = "<file_sha256>"
"""Shown in place of ``file_sha256`` outside ``PARQUET``."""
CATALOG = "c" * 64
PARQUET_PIN = "0" * 64
DATASET = "example.observations"
FIXTURE_CATALOGUE = "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
"""The identity of the v1 catalogue in ``tests/fixtures/archive_v1`` (three ``ons-pay`` tables)."""
_ENDPOINT = f"https://{'0123456789abcdef' * 2}.r2.cloudflarestorage.com"
READER = {
    "DPL_CURATED_BUCKET": "example-bucket",
    "DPL_CURATED_ENDPOINT": _ENDPOINT,
    "DPL_CURATED_READ_ACCESS_KEY_ID": "c" * 32,
    "DPL_CURATED_READ_SECRET_ACCESS_KEY": "d" * 64,
}
"""Shaped like the curated archive's reader settings; none is real."""
LAB_QUERY = "SELECT i, CAST(i AS DOUBLE) / 3 AS third, NULL::VARCHAR AS gap FROM range(?) t(i)"
"""The query of the lab's own export test."""


def _plain(value: Any) -> Any:
    """A result as plain JSON data; anything else is a mistake in the scenario code."""
    if value is None or isinstance(value, bool | int | float | str):
        return value
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    raise TypeError(f"not plain data: {type(value).__name__}")


def _raised(error: BaseException) -> str:
    """The exception and how it was chained; an ``OSError`` by its type, whose text varies."""
    shown = type(error).__name__
    if not isinstance(error, OSError):
        shown += f": {error}"
    if error.__cause__ is not None:
        cause = error.__cause__
        detail = "" if isinstance(cause, OSError) else f": {cause}"
        shown += f" (from {type(cause).__name__}{detail})"
    elif error.__suppress_context__:
        shown += " (from None)"
    elif error.__context__ is not None:
        shown += f" (while handling {type(error.__context__).__name__})"
    return f"raised {shown}"


@contextmanager
def _swapped(owner: Any, **values: Any) -> Iterator[None]:
    """Replace attributes of a module, restoring the original objects afterwards."""
    saved = {name: vars(owner)[name] for name in values}
    for name, value in values.items():
        setattr(owner, name, value)
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(owner, name, value)


class _Labels:
    """Shows the paths below a work directory as ``<work>/...``, with ``/`` separators."""

    def __init__(self, work: Path) -> None:
        self.forms = sorted(
            {text for form in (work, work.resolve()) for text in (str(form), form.as_posix())},
            key=len,
            reverse=True,
        )

    def __call__(self, value: Any) -> Any:
        if isinstance(value, Path):
            value = str(value)
        if isinstance(value, str):
            for form in self.forms:
                value = value.replace(form, "<work>")
            return value.replace("\\", "/")
        if isinstance(value, dict):
            return {key: self(item) for key, item in value.items()}
        if isinstance(value, list | tuple):
            return [self(item) for item in value]
        return value


def _listing(root: Path) -> Any:
    """Every file and directory below ``root``, relative, or a note that it does not exist."""
    if not root.exists():
        return "<absent>"
    return sorted(
        path.relative_to(root).as_posix() + ("/" if path.is_dir() else "")
        for path in root.rglob("*")
    )


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


# Stand-ins for the export: a table with pyarrow's attributes, a pyarrow.parquet module that
# writes the table as JSON, and an engine that returns a scripted table, all recording each call.


class _Schema:
    def __init__(self, text: str) -> None:
        self.text = text

    def equals(self, other: Any) -> bool:
        return isinstance(other, _Schema) and other.text == self.text


class _Table:
    def __init__(self, columns: Sequence[str], rows: Sequence[Sequence[Any]], schema: str) -> None:
        self.column_names = list(columns)
        self.rows = [list(row) for row in rows]
        self.num_rows = len(self.rows)
        self.schema = _Schema(schema)

    def to_pylist(self) -> list[dict[str, Any]]:
        return [dict(zip(self.column_names, row, strict=True)) for row in self.rows]

    def payload(self) -> bytes:
        document = {"columns": self.column_names, "rows": self.rows, "schema": self.schema.text}
        return json.dumps(document, separators=(",", ":")).encode()


class _Parquet:
    """A ``pyarrow.parquet`` stand-in; ``write`` and ``read`` may replace either step."""

    def __init__(
        self,
        log: list[str],
        labels: _Labels,
        *,
        write: Callable[[Path], object] | None = None,
        read: Callable[[Path], Any] | None = None,
    ) -> None:
        self.log = log
        self.labels = labels
        self.write = write
        self.read = read

    def write_table(self, table: _Table, where: Path) -> None:
        self.log.append(f"write_table({self.labels(where)})")
        where.write_bytes(table.payload())
        if self.write is not None:
            self.write(where)

    def read_table(self, where: Path) -> Any:
        self.log.append(f"read_table({self.labels(where)})")
        if self.read is not None:
            return self.read(where)
        document = json.loads(where.read_bytes())
        return _Table(document["columns"], document["rows"], document["schema"])


class _Engine:
    def __init__(self, log: list[str], answer: Any) -> None:
        self.log = log
        self.answer = answer

    def arrow(self, sql: str, parameters: Sequence[object]) -> Any:
        self.log.append(f"engine.arrow({sql!r}, {parameters!r})")
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def _fail(error: Exception) -> Callable[[Path], None]:
    def fail(where: Path) -> None:
        raise error

    return fail


def _export_run(
    subject: Any,
    work: Path,
    target: Path,
    answer: Any,
    *,
    parameters: Sequence[object] = (5,),
    write: Callable[[Path], object] | None = None,
    read: Callable[[Path], Any] | None = None,
    missing: bool = False,
) -> dict[str, Any]:
    """Export ``answer`` through the stand-ins: the calls in order, the outcome, the files."""
    labels = _Labels(work)
    log: list[str] = []
    parquet = _Parquet(log, labels, write=write, read=read)

    def importer(name: str) -> Any:
        log.append(f"import_module({name!r})")
        if missing:
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return parquet

    engine = _Engine(log, answer)
    with _swapped(subject.export, import_module=importer):
        try:
            report = subject.export.export_parquet(engine, "SELECT 1", parameters, target)
        except Exception as error:
            outcome: Any = _raised(error)
            digest = None
        else:
            outcome = labels(report.describe())
            digest = report.file_sha256
    result: dict[str, Any] = {"calls": log, "outcome": outcome, "files": _listing(work)}
    if digest is not None:
        result["target is the file digested"] = _sha(target.read_bytes()) == digest
    return result


def _table(columns: Sequence[str], rows: Sequence[Sequence[Any]], schema: str = "s") -> _Table:
    return _Table(columns, rows, schema)


def _existing_file(root: Path) -> None:
    (root / "out").mkdir()
    (root / "out" / "result.parquet").write_bytes(b"x")


def _existing_directory(root: Path) -> None:
    (root / "out" / "result.parquet").mkdir(parents=True)


def module_surface(subject: Any, work: Path) -> dict[str, Any]:
    """Module globals (the lab's tests patch none, callers may), signatures and documentation."""
    export, source, tables = subject.export, subject.source, subject.tables

    def public(module: Any) -> list[str]:
        return sorted(name for name in vars(module) if not name.startswith("_"))

    def documented(function: Any) -> str:
        return inspect.cleandoc(function.__doc__ or "")

    return {
        "export globals": public(export),
        "source globals": public(source),
        "ParquetExport fields": [field.name for field in fields(export.ParquetExport)],
        "ParquetExport slots": list(export.ParquetExport.__slots__),
        "ParquetExport is frozen": export.ParquetExport.__dataclass_params__.frozen,
        "ExportError bases": [cls.__name__ for cls in export.ExportError.__mro__],
        "ExportError is a PublicationError": issubclass(
            export.ExportError, tables.PublicationError
        ),
        "export signatures": {
            name: str(inspect.signature(getattr(export, name)))
            for name in ("export_parquet", "_content")
        },
        "source signatures": {
            name: str(inspect.signature(getattr(source, name)))
            for name in ("source_from_catalog", "resolve_pinned_source")
        },
        "docstrings": {
            "ExportError": documented(export.ExportError),
            "export_parquet": documented(export.export_parquet),
            "source_from_catalog": documented(source.source_from_catalog),
            "resolve_pinned_source": documented(source.resolve_pinned_source),
        },
        "the table contract is re-exported": {
            name: getattr(source, name) is getattr(tables, name)
            for name in (
                "PublicationError",
                "Row",
                "SourceTable",
                "canonical_sha256",
                "canonical_value",
            )
        },
        "the Parquet reader is re-exported": (
            source.read_parquet_rows is subject.parquet_rows.read_parquet_rows
        ),
        "the curated-read role": source.StorageRole.CURATED_READ.value,
        "SourceTable fields": [field.name for field in fields(source.SourceTable)],
    }


def descriptions(subject: Any, work: Path) -> dict[str, Any]:
    """``ParquetExport.describe()``: its keys, their order and values."""
    labels = _Labels(work)
    build = subject.export.ParquetExport
    cases = {
        "absolute path": build(
            work / "out" / "result.parquet", 5, ("i", "third", "gap"), "a" * 64, "b" * 64
        ),
        "relative path": build(Path("out") / "result.parquet", 0, (), "c" * 64, "d" * 64),
        "unicode names": build(work / "résumé.parquet", 1, ("ünï", "名前"), "e" * 64, "f" * 64),
    }
    return {name: labels(report.describe()) for name, report in cases.items()}


def export_steps(subject: Any, work: Path) -> dict[str, Any]:
    """Every step of ``export_parquet`` and what it leaves, with stand-ins for its drivers."""
    results: dict[str, Any] = {}
    rows: list[list[Any]] = [[1, "x"], [2, None], [3, "ü"]]

    def case(name: str, target: str, answer: Any, **options: Any) -> None:
        root = work / name
        root.mkdir()
        prepare = options.pop("prepare", None)
        if prepare is not None:
            prepare(root)
        results[name] = _export_run(subject, root, root / target, answer, **options)

    case("exports", "out/result.parquet", _table(("a", "b"), rows))
    case("parameters as a list", "out/result.parquet", _table(("a",), [[1]]), parameters=[1, "x"])
    case("no parameters", "out/result.parquet", _table(("a",), [[1]]), parameters=())
    case("no rows", "out/result.parquet", _table(("a", "b"), []))
    case("no columns", "out/result.parquet", _table((), []))
    case("rows in another order", "out/result.parquet", _table(("a", "b"), rows[::-1]))
    case("nested target", "x/y/z/result.parquet", _table(("a",), [[1]]))
    case("target in an existing directory", "result.parquet", _table(("a",), [[1]]))
    relative = work / "relative target"
    relative.mkdir()
    with chdir(relative):
        results["relative target"] = _export_run(
            subject, relative, Path("out") / "result.parquet", _table(("a",), [[1]])
        )
    for index, name in enumerate(
        ("result", ".hidden.parquet", "with space.parquet", "ünï.parquet", "a.b.c")
    ):
        case(f"temporary name {index}", f"out/{name}", _table(("a",), [[1]]))
    case("target exists", "out/result.parquet", _table(("a",), [[1]]), prepare=_existing_file)
    case(
        "target is a directory",
        "out/result.parquet",
        _table(("a",), [[1]]),
        prepare=_existing_directory,
    )
    case("duplicate column names", "out/result.parquet", _table(("a", "a"), [[1, 2]]))
    case("non-finite number", "out/result.parquet", _table(("a",), [[float("nan")]]))
    case("infinite number", "out/result.parquet", _table(("a",), [[float("-inf")]]))
    case("unsupported value", "out/result.parquet", _table(("a",), [[[1, 2]]]))
    case(
        "schema differs on reading back",
        "out/result.parquet",
        _table(("a",), [[1]]),
        read=lambda where: _table(("a",), [[1]], "other"),
    )
    case(
        "content differs on reading back",
        "out/result.parquet",
        _table(("a",), [[1]]),
        read=lambda where: _table(("a",), [[2]]),
    )
    case(
        "columns differ on reading back",
        "out/result.parquet",
        _table(("a",), [[1]]),
        read=lambda where: _table(("b",), [[1]]),
    )
    case(
        "duplicate columns on reading back",
        "out/result.parquet",
        _table(("a",), [[1]]),
        read=lambda where: _table(("a", "a"), [[1, 1]]),
    )
    case(
        "write fails",
        "out/result.parquet",
        _table(("a",), [[1]]),
        write=_fail(OSError("disk full")),
    )
    case(
        "write is refused",
        "out/result.parquet",
        _table(("a",), [[1]]),
        write=_fail(PermissionError("denied")),
    )
    case(
        "write fails otherwise",
        "out/result.parquet",
        _table(("a",), [[1]]),
        write=_fail(ValueError("unsupported")),
    )
    case(
        "read fails",
        "out/result.parquet",
        _table(("a",), [[1]]),
        read=_fail(OSError("unreadable")),
    )
    case(
        "read fails otherwise",
        "out/result.parquet",
        _table(("a",), [[1]]),
        read=_fail(RuntimeError("corrupt")),
    )
    case(
        "target appears as a file during the write",
        "out/result.parquet",
        _table(("a",), [[1]]),
        write=lambda where: (where.parent / "result.parquet").write_bytes(b"other"),
    )
    case(
        "target appears as a directory during the write",
        "out/result.parquet",
        _table(("a",), [[1]]),
        write=lambda where: (where.parent / "result.parquet" / "inner").mkdir(parents=True),
    )
    case("pyarrow is missing", "out/result.parquet", _table(("a",), [[1]]), missing=True)
    case("the engine fails", "out/result.parquet", RuntimeError("query failed"))
    case(
        "the parent is a file",
        "file/result.parquet",
        _table(("a",), [[1]]),
        prepare=lambda root: (root / "file").write_bytes(b"x"),
    )
    return results


def _arrow_cases(pyarrow: Any) -> dict[str, Any]:
    """Arrow tables of every common type, and some the content hash refuses."""
    decimal = import_module("decimal")
    datetime = import_module("datetime")
    timestamp = datetime.datetime(2024, 2, 29, 12, 34, 56, 789000)
    return {
        "integers": pyarrow.table(
            {
                "int8": pyarrow.array([-1, 2], pyarrow.int8()),
                "int64": pyarrow.array([2**62, -(2**62)], pyarrow.int64()),
                "uint32": pyarrow.array([0, 2**32 - 1], pyarrow.uint32()),
            }
        ),
        "floats": pyarrow.table(
            {
                "float32": pyarrow.array([0.1, -2.5], pyarrow.float32()),
                "float64": pyarrow.array([1 / 3, 1e300], pyarrow.float64()),
            }
        ),
        "strings and nulls": pyarrow.table(
            {
                "text": pyarrow.array(["ü", None, "名前"], pyarrow.string()),
                "large": pyarrow.array(["a", "b", None], pyarrow.large_string()),
                "flag": pyarrow.array([True, None, False], pyarrow.bool_()),
                "nothing": pyarrow.array([None, None, None], pyarrow.null()),
            }
        ),
        "dates and times": pyarrow.table(
            {
                "day": pyarrow.array([datetime.date(2024, 2, 29)], pyarrow.date32()),
                "moment": pyarrow.array([timestamp], pyarrow.timestamp("us")),
                "nanos": pyarrow.array([timestamp], pyarrow.timestamp("ns")),
            }
        ),
        "decimals and bytes": pyarrow.table(
            {
                "amount": pyarrow.array([decimal.Decimal("1.50")], pyarrow.decimal128(10, 2)),
                "payload": pyarrow.array([b"\x00\xff"], pyarrow.binary()),
            }
        ),
        "no rows": pyarrow.table({"a": pyarrow.array([], pyarrow.int64())}),
        "duplicate names": pyarrow.Table.from_arrays(
            [pyarrow.array([1]), pyarrow.array([2])], names=["a", "a"]
        ),
        "not a number": pyarrow.table({"a": pyarrow.array([float("nan")])}),
        "lists": pyarrow.table({"a": pyarrow.array([[1, 2]])}),
        "structs": pyarrow.table({"a": pyarrow.array([{"b": 1}])}),
        "times of day": pyarrow.table({"a": pyarrow.array([datetime.time(1, 2)])}),
        "durations": pyarrow.table({"a": pyarrow.array([datetime.timedelta(seconds=1)])}),
    }


def _real_export(subject: Any, work: Path, engine: Any, sql: str, parameters: Any) -> Any:
    """Export with the real pyarrow: the outcome and files, and the Parquet bytes' digest."""
    labels = _Labels(work)
    target = work / "out" / "result.parquet"
    try:
        report = subject.export.export_parquet(engine, sql, parameters, target)
    except Exception as error:
        return {"outcome": _raised(error), "files": _listing(work)}
    payload = target.read_bytes()
    return {
        "outcome": labels({**report.describe(), "file_sha256": DIGEST}),
        "files": _listing(work),
        "target is the file digested": _sha(payload) == report.file_sha256,
        PARQUET: {"file_sha256": report.file_sha256, "bytes": len(payload)},
    }


def pyarrow_exports(subject: Any, work: Path) -> dict[str, Any]:
    """``export_parquet`` with real pyarrow, on tables a stand-in engine returns."""
    pyarrow = import_module("pyarrow")
    results: dict[str, Any] = {}
    for name, table in _arrow_cases(pyarrow).items():
        root = work / name
        root.mkdir()
        results[name] = _real_export(subject, root, _Engine([], table), "SELECT 1", ())
    return results


DUCKDB_QUERIES: dict[str, tuple[str, Sequence[object]]] = {
    "the lab's test query": (LAB_QUERY, (5,)),
    "typed columns": (
        "SELECT 1::TINYINT AS tiny, 2::BIGINT AS big, 'x'::VARCHAR AS text, "
        "DATE '2024-02-29' AS day, TIMESTAMP '2024-02-29 12:34:56.789' AS moment, "
        "1.25::DECIMAL(10, 2) AS amount, true AS flag, NULL::INTEGER AS gap",
        (),
    ),
    "parameters": ("SELECT ?::VARCHAR AS a, ?::INTEGER AS b", ["x", 2]),
    "no rows": ("SELECT i FROM range(0) t(i)", ()),
    "duplicate names": ("SELECT 1 AS a, 2 AS a", ()),
    "not a number": ("SELECT 'nan'::DOUBLE AS x", ()),
    "lists": ("SELECT [1, 2] AS l", ()),
    "a MotherDuck reference": ("SELECT * FROM 'md:example_db'", ()),
}


def duckdb_exports(subject: Any, work: Path) -> dict[str, Any]:
    """``export_parquet`` on the lab's local engine, as the lab's own test runs it."""
    results: dict[str, Any] = {}
    with subject.engine.AnalyticalEngine.local() as engine:
        for name, (sql, parameters) in DUCKDB_QUERIES.items():
            root = work / name
            root.mkdir()
            results[name] = _real_export(subject, root, engine, sql, parameters)
        root = work / "the target exists"
        root.mkdir()
        _real_export(subject, root, engine, LAB_QUERY, (5,))
        results["the target exists"] = _real_export(subject, root, engine, LAB_QUERY, (5,))
    return results


def _cache(subject: Any, root: Path, *keys: str) -> Path:
    """A cache (or local archive) holding the named objects of the fixture archive."""
    for key in keys:
        path = root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes((subject.fixtures / "archive_v1" / key).read_bytes())
    root.mkdir(parents=True, exist_ok=True)
    return root


def _fixture_tables(subject: Any) -> list[tuple[str, str]]:
    """``(dataset_id, parquet_sha256)`` of the fixture catalogue's tables."""
    manifest = subject.fixtures / "archive_v1" / "catalog" / "v1" / f"{FIXTURE_CATALOGUE}.json"
    document = json.loads(manifest.read_bytes())
    return [(table["dataset_id"], table["parquet_sha256"]) for table in document["tables"]]


def _every_key(subject: Any) -> list[str]:
    keys = [f"catalog/v1/{FIXTURE_CATALOGUE}.json"]
    return keys + [f"parquet/v1/{digest}.parquet" for _, digest in _fixture_tables(subject)]


def _source_table(subject: Any, resolved: Any) -> dict[str, Any]:
    table, size = resolved
    return {
        "type": type(table).__name__,
        "dataset_id": table.dataset_id,
        "name": table.name,
        "columns": table.columns,
        "keys": table.keys,
        "catalog_sha256": table.catalog_sha256,
        "parquet_sha256": table.parquet_sha256,
        "rows": [repr(row) for row in table.rows],
        "content_sha256": subject.tables.canonical_sha256(table.column_names, table.rows),
        "size_bytes": size,
    }


def _source_outcome(subject: Any, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """The table and size ``function(*args, **kwargs)`` returned, or what it raised."""
    try:
        return _source_table(subject, function(*args, **kwargs))
    except Exception as error:
        return _raised(error)


class _Roles:
    """Records the storage roles the source resolves (through the real code) and opens."""

    def __init__(self, subject: Any, remote: Path) -> None:
        self.subject = subject
        self.remote = remote
        self.calls: list[Any] = []
        self.resolve = subject.source.resolve_object_store

    def resolved(self, role: Any, **options: Any) -> Any:
        settings = self.resolve(role, **options)
        self.calls.append(
            {
                "role": role.value,
                "options": sorted(options),
                "environ": sorted(options.get("environ") or ()),
                "root": None if options.get("root") is None else "<root>",
                "describe": settings.describe(),
            }
        )

        def opened() -> Any:
            self.calls.append("open()")
            return self.subject.LocalBlobStore(self.remote)

        return SimpleNamespace(open=opened)


def pinned_sources(subject: Any, work: Path) -> dict[str, Any]:
    """Tables of the fixture catalogue resolved from a cache and from an archive."""
    source = subject.source
    results: dict[str, Any] = {}
    cache = _cache(subject, work / "cache", *_every_key(subject))
    for dataset_id, digest in _fixture_tables(subject):
        results[f"cache {dataset_id}"] = _source_outcome(
            subject,
            source.source_from_catalog,
            dataset_id,
            FIXTURE_CATALOGUE,
            digest,
            backend="cache",
            cache_root=cache,
        )
    dataset_id, digest = _fixture_tables(subject)[0]
    first = source.source_from_catalog(
        dataset_id, FIXTURE_CATALOGUE, digest, backend="cache", cache_root=cache
    )
    again = source.resolve_pinned_source(
        dataset_id, FIXTURE_CATALOGUE, digest, backend="cache", cache_root=cache
    )
    results["the resolver returns the same table"] = again == first
    remote = _cache(subject, work / "remote", *_every_key(subject))
    roles = _Roles(subject, remote)
    reader = work / "reader"
    with _swapped(source, resolve_object_store=roles.resolved):
        results["r2"] = _source_outcome(
            subject,
            source.resolve_pinned_source,
            dataset_id,
            FIXTURE_CATALOGUE,
            digest,
            backend="r2",
            cache_root=reader,
            environ=READER,
        )
        results["r2 storage"] = roles.calls
        results["r2 cache"] = _listing(reader)
        roles.calls = []
        results["r2 root"] = _source_outcome(
            subject,
            source.source_from_catalog,
            dataset_id,
            FIXTURE_CATALOGUE,
            digest,
            backend="r2",
            cache_root=reader,
            environ=READER,
            root=work / "settings",
        )
        results["r2 root storage"] = roles.calls
    results["cache after r2"] = _source_outcome(
        subject,
        source.source_from_catalog,
        dataset_id,
        FIXTURE_CATALOGUE,
        digest,
        backend="cache",
        cache_root=reader,
    )
    results.update(_contract_refusals(subject, work, cache))
    return results


def _contract_refusals(subject: Any, work: Path, cache: Path) -> dict[str, Any]:
    """The Parquet reader's refusals, through a catalogue whose entry disagrees with the file."""
    source = subject.source
    dataset_id, digest = _fixture_tables(subject)[0]
    real = source.DataCatalog(cache).load(source.DatasetPin(dataset_id, FIXTURE_CATALOGUE, digest))
    pyarrow = import_module("pyarrow")
    parquet = import_module("pyarrow.parquet")
    nan_file = work / "nan.parquet"
    parquet.write_table(pyarrow.table({"value": [float("nan")]}), nan_file)

    def catalogue_of(path: Path, columns: Any, rows: int) -> Any:
        definition = SimpleNamespace(
            dataset_id=DATASET, name="observations", columns=columns, grain=(columns[0][0],)
        )
        entry = SimpleNamespace(
            definition=definition,
            catalog_sha256=CATALOG,
            parquet_sha256=PARQUET_PIN,
            rows=rows,
            size_bytes=1,
        )

        class Catalogue:
            def __init__(self, cache_root: Path, *, store: Any = None) -> None:
                pass

            def load(self, pin: Any) -> Any:
                return SimpleNamespace(entry=entry, path=path)

        return Catalogue

    columns = real.entry.definition.columns
    renamed = (("other", columns[0][1]), *columns[1:])
    cases = {
        "contract columns differ": catalogue_of(real.path, renamed, real.entry.rows),
        "contract columns reordered": catalogue_of(
            real.path, (columns[1], columns[0], *columns[2:]), real.entry.rows
        ),
        "contract row count differs": catalogue_of(real.path, columns, real.entry.rows + 1),
        "contract non-finite number": catalogue_of(nan_file, (("value", "DOUBLE"),), 1),
    }
    results: dict[str, Any] = {}
    for name, catalogue in cases.items():
        with _swapped(source, DataCatalog=catalogue):
            for function in ("source_from_catalog", "resolve_pinned_source"):
                results[f"{name} {function}"] = _source_outcome(
                    subject,
                    getattr(source, function),
                    DATASET,
                    CATALOG,
                    PARQUET_PIN,
                    backend="cache",
                    cache_root=work,
                )
    return results


def stand_in_sources(subject: Any, work: Path) -> dict[str, Any]:
    """The ``SourceTable`` built from a catalogue entry: names, fields, calls and refusals."""
    source = subject.source
    labels = _Labels(work)
    log: list[Any] = []
    opened = object()

    def catalogue_of(name: str, grain: Any = ("year",)) -> Any:
        definition = SimpleNamespace(
            dataset_id="example-family.observations",
            name=name,
            columns=(("year", "INTEGER"), ("value", "DOUBLE")),
            grain=grain,
        )
        entry = SimpleNamespace(
            definition=definition,
            catalog_sha256="a" * 64,
            parquet_sha256="b" * 64,
            rows=2,
            size_bytes=4096,
        )

        class Catalogue:
            def __init__(self, cache_root: Path, *, store: Any = None) -> None:
                log.append(
                    {
                        "catalogue": labels(cache_root),
                        "store": "opened" if store is opened else repr(store),
                    }
                )

            def load(self, pin: Any) -> Any:
                log.append({"load": [pin.dataset_id, pin.catalog_sha256, pin.parquet_sha256]})
                log.append({"columns": list(pin.columns)})
                return SimpleNamespace(entry=entry, path=work / "cache" / "table.parquet")

        return Catalogue

    def reader(path: Path, columns: Any, expected_rows: int) -> Any:
        log.append({"read_parquet_rows": [labels(path), columns, expected_rows]})
        return ((2020, 1.5), (2021, None))

    def resolved(role: Any, **options: Any) -> Any:
        log.append({"resolve_object_store": role.value, "options": sorted(options)})
        return SimpleNamespace(open=lambda: opened)

    results: dict[str, Any] = {}
    names = (
        "observations",
        "Weekly-Pay",
        "weekly-pay-2024",
        "UPPER",
        "MiXeD-Case_name",
        "a--b",
        "-leading",
        "9-lives",
        "with space",
        "ünï-code",
        "x" * 47,
        "x" * 48,
        "",
    )
    with _swapped(source, read_parquet_rows=reader, resolve_object_store=resolved):
        for name in names:
            with _swapped(source, DataCatalog=catalogue_of(name)):
                log.clear()
                results[f"name {name!r}"] = _source_outcome(
                    subject,
                    source.source_from_catalog,
                    DATASET,
                    CATALOG,
                    PARQUET_PIN,
                    backend="cache",
                    cache_root=work / "cache",
                )
        for backend in ("cache", "r2"):
            with _swapped(source, DataCatalog=catalogue_of("observations")):
                log.clear()
                results[f"{backend} calls"] = {
                    "outcome": _source_outcome(
                        subject,
                        source.resolve_pinned_source,
                        DATASET,
                        CATALOG,
                        PARQUET_PIN,
                        backend=backend,
                        cache_root=work / "cache",
                        environ={"A": "1"},
                        root=work,
                    ),
                    "calls": list(log),
                }
        for name, grain in (("no keys", ()), ("unknown key", ("month",))):
            with _swapped(source, DataCatalog=catalogue_of("observations", grain)):
                results[name] = _source_outcome(
                    subject,
                    source.source_from_catalog,
                    DATASET,
                    CATALOG,
                    PARQUET_PIN,
                    backend="cache",
                    cache_root=work,
                )
    return results


def refusals(subject: Any, work: Path) -> dict[str, Any]:
    """Every refusal of both functions; the resolver raises a catalogue's as a PublicationError."""
    source = subject.source
    tables = _fixture_tables(subject)
    (dataset_id, digest), (other_id, other_digest) = tables[0], tables[1]
    empty = work / "empty"
    empty.mkdir()
    full = _cache(subject, work / "full", *_every_key(subject))
    catalogue_only = _cache(subject, work / "catalogue only", _every_key(subject)[0])
    corrupt = _cache(subject, work / "corrupt", *_every_key(subject))
    artifact = corrupt / f"parquet/v1/{digest}.parquet"
    payload = bytearray(artifact.read_bytes())
    payload[-5] ^= 1
    artifact.write_bytes(bytes(payload))
    longer = _cache(subject, work / "longer", *_every_key(subject))
    (longer / f"parquet/v1/{digest}.parquet").write_bytes(bytes(payload) + b"x")
    shorter = _cache(subject, work / "shorter", *_every_key(subject))
    (shorter / f"parquet/v1/{digest}.parquet").write_bytes(bytes(payload)[:-1])
    changed = _cache(subject, work / "changed catalogue", *_every_key(subject))
    manifest = changed / f"catalog/v1/{FIXTURE_CATALOGUE}.json"
    manifest.write_bytes(manifest.read_bytes().replace(b'"rows":5', b'"rows":6'))
    cases: dict[str, tuple[str, str, str, str, Path]] = {
        "backend s3": (dataset_id, FIXTURE_CATALOGUE, digest, "s3", full),
        "backend R2": (dataset_id, FIXTURE_CATALOGUE, digest, "R2", full),
        "backend empty": (dataset_id, FIXTURE_CATALOGUE, digest, "", full),
        "backend with a space": (dataset_id, FIXTURE_CATALOGUE, digest, "cache ", full),
        "backend before the pin": ("Bad", "latest", "latest", "local", full),
        "dataset upper case": ("Example.observations", CATALOG, PARQUET_PIN, "cache", empty),
        "dataset without a table": ("example", CATALOG, PARQUET_PIN, "cache", empty),
        "dataset with two dots": ("example.a.b", CATALOG, PARQUET_PIN, "cache", empty),
        "dataset table with a dash": ("example.a-b", CATALOG, PARQUET_PIN, "cache", empty),
        "catalogue latest": (DATASET, "latest", PARQUET_PIN, "cache", empty),
        "catalogue upper case": (DATASET, "C" * 64, PARQUET_PIN, "cache", empty),
        "catalogue too short": (DATASET, "c" * 63, PARQUET_PIN, "cache", empty),
        "catalogue too long": (DATASET, "c" * 65, PARQUET_PIN, "cache", empty),
        "parquet latest": (DATASET, CATALOG, "latest", "cache", empty),
        "parquet empty": (DATASET, CATALOG, "", "cache", empty),
        "unknown gdp-resilience table": (
            "gdp-resilience.unknown",
            CATALOG,
            PARQUET_PIN,
            "cache",
            empty,
        ),
        "unknown ons-pay table": ("ons-pay.unknown", CATALOG, PARQUET_PIN, "cache", empty),
        "catalogue not cached": (dataset_id, CATALOG, PARQUET_PIN, "cache", empty),
        "generic catalogue not cached": (DATASET, CATALOG, PARQUET_PIN, "cache", empty),
        "v1 catalogue read as generic": (DATASET, FIXTURE_CATALOGUE, digest, "cache", full),
        "dataset not in the catalogue": (other_id, FIXTURE_CATALOGUE, digest, "cache", full),
        "parquet not in the catalogue": (
            dataset_id,
            FIXTURE_CATALOGUE,
            other_digest,
            "cache",
            full,
        ),
        "table not cached": (dataset_id, FIXTURE_CATALOGUE, digest, "cache", catalogue_only),
        "table changed": (dataset_id, FIXTURE_CATALOGUE, digest, "cache", corrupt),
        "table longer": (dataset_id, FIXTURE_CATALOGUE, digest, "cache", longer),
        "table shorter": (dataset_id, FIXTURE_CATALOGUE, digest, "cache", shorter),
        "catalogue changed": (dataset_id, FIXTURE_CATALOGUE, digest, "cache", changed),
        "r2 pin before settings": ("example.Observations", CATALOG, PARQUET_PIN, "r2", empty),
        "r2 without settings": (dataset_id, FIXTURE_CATALOGUE, digest, "r2", empty),
    }
    results: dict[str, Any] = {}
    for name, (dataset, catalogue, parquet, backend, cache) in cases.items():
        for function in ("source_from_catalog", "resolve_pinned_source"):
            results[f"{name} {function}"] = _source_outcome(
                subject,
                getattr(source, function),
                dataset,
                catalogue,
                parquet,
                backend=backend,
                cache_root=cache,
                environ={},
            )
    results["caches after the refusals"] = {
        path.name: _listing(path) for path in (empty, catalogue_only)
    }
    return results


def resolver_arguments(subject: Any, work: Path) -> dict[str, Any]:
    """What the resolver passes on, and which errors it turns into a PublicationError."""
    source = subject.source
    labels = _Labels(work)
    log: list[Any] = []
    try:
        source.resolve_object_store(source.StorageRole.CURATED_READ, environ={})
    except Exception as error:
        missing_settings = error
    else:
        raise AssertionError("the curated-read role resolved without settings")

    # A subclass of the catalogue's refusal, which the resolver must catch as well.
    refusal = type("Refusal", (source.ResearchDataError,), {})
    answers: dict[str, Any] = {
        "returns": ("table", 1),
        "catalogue refusal": source.ResearchDataError("Refused by the catalogue."),
        "empty catalogue refusal": source.ResearchDataError(),
        "catalogue refusal subclass": refusal("A subclass."),
        "publication error": subject.tables.PublicationError("Not published."),
        "value error": ValueError("Not a catalogue refusal."),
        "missing settings": missing_settings,
    }
    current: list[Any] = []

    def source_from_catalog(*args: Any, **kwargs: Any) -> Any:
        log.append({"args": labels(list(args)), "kwargs": labels(kwargs)})
        if isinstance(current[0], Exception):
            raise current[0]
        return current[0]

    results: dict[str, Any] = {}
    with _swapped(source, source_from_catalog=source_from_catalog):
        for name, answer in answers.items():
            current[:] = [answer]
            log.clear()
            try:
                outcome: Any = list(
                    source.resolve_pinned_source(
                        DATASET, CATALOG, PARQUET_PIN, backend="r2", cache_root=work / "cache"
                    )
                )
            except Exception as error:
                outcome = _raised(error)
            results[name] = {"outcome": outcome, "calls": list(log)}
        current[:] = [answers["returns"]]
        log.clear()
        source.resolve_pinned_source(
            DATASET,
            CATALOG,
            PARQUET_PIN,
            backend="cache",
            cache_root=work,
            environ={"A": "1"},
            root=work / "root",
        )
        results["with every option"] = list(log)
    return results


def scenarios() -> dict[str, Callable[[Any, Path], Any]]:
    """Every scenario group, run in its own empty work directory."""
    return {
        "modules": module_surface,
        "describe": descriptions,
        "export steps": export_steps,
        "pyarrow exports": pyarrow_exports,
        "duckdb exports": duckdb_exports,
        "pinned sources": pinned_sources,
        "stand-in sources": stand_in_sources,
        "refusals": refusals,
        "resolver arguments": resolver_arguments,
    }


# Frozen from the lab: {group: _plain(run(subject, work)) for each scenario group}.
FROZEN: dict[str, Any] = {
    "modules": {
        "export globals": [
            "AnalyticalEngine",
            "Any",
            "ExportError",
            "ParquetExport",
            "Path",
            "PublicationError",
            "Sequence",
            "annotations",
            "canonical_sha256",
            "dataclass",
            "export_parquet",
            "hashlib",
            "import_module",
        ],
        "source globals": [
            "DataCatalog",
            "DatasetPin",
            "Mapping",
            "Path",
            "PublicationError",
            "ResearchDataError",
            "Row",
            "SourceTable",
            "StorageRole",
            "annotations",
            "canonical_sha256",
            "canonical_value",
            "read_parquet_rows",
            "resolve_object_store",
            "resolve_pinned_source",
            "source_from_catalog",
        ],
        "ParquetExport fields": ["path", "rows", "columns", "file_sha256", "content_sha256"],
        "ParquetExport slots": ["path", "rows", "columns", "file_sha256", "content_sha256"],
        "ParquetExport is frozen": True,
        "ExportError bases": [
            "ExportError",
            "PublicationError",
            "RuntimeError",
            "Exception",
            "BaseException",
            "object",
        ],
        "ExportError is a PublicationError": True,
        "export signatures": {
            "export_parquet": (
                "(engine: 'AnalyticalEngine', sql: 'str', parameters: 'Sequence[object]', path: "
                "'Path') -> 'ParquetExport'"
            ),
            "_content": "(table: 'Any') -> 'tuple[tuple[str, ...], str]'",
        },
        "source signatures": {
            "source_from_catalog": (
                "(dataset_id: 'str', catalog_sha256: 'str', parquet_sha256: 'str', *, backend: "
                "'str', cache_root: 'Path', environ: 'Mapping[str, str] | None' = None, root: "
                "'Path | None' = None) -> 'tuple[SourceTable, int]'"
            ),
            "resolve_pinned_source": (
                "(dataset_id: 'str', catalog_sha256: 'str', parquet_sha256: 'str', *, backend: "
                "'str', cache_root: 'Path', environ: 'Mapping[str, str] | None' = None, root: "
                "'Path | None' = None) -> 'tuple[SourceTable, int]'"
            ),
        },
        "docstrings": {
            "ExportError": (
                "The Parquet file could not be written or did not verify.\n\nA "
                ":class:`PublicationError`, so a caller that reports refused publications "
                "(the\nMotherDuck CLI's ``query --parquet-out``) reports it without importing "
                "this module."
            ),
            "export_parquet": (
                "Write one ``SELECT`` result to ``path`` as Parquet, verified by reading it back."
            ),
            "source_from_catalog": (
                "Resolve exact pins through the verified research archive; return the table and "
                'size.\n\n``backend="cache"`` reads only the local verified cache; ``"r2"`` may '
                "fill it from the\ncurated archive with the ``curated-read`` role."
            ),
            "resolve_pinned_source": (
                ":func:`source_from_catalog` as the provider CLIs' source resolver.\n\nThe "
                "provider CLIs sit below the research catalogue and cannot name "
                "its\n:class:`ResearchDataError`, so a catalogue refusal is raised as "
                "a\n:class:`PublicationError` with the same message. They report both the same "
                "way (exit 4\nand the message), so their output does not change."
            ),
        },
        "the table contract is re-exported": {
            "PublicationError": True,
            "Row": True,
            "SourceTable": True,
            "canonical_sha256": True,
            "canonical_value": True,
        },
        "the Parquet reader is re-exported": True,
        "the curated-read role": "curated-read",
        "SourceTable fields": [
            "dataset_id",
            "name",
            "columns",
            "keys",
            "catalog_sha256",
            "parquet_sha256",
            "rows",
        ],
    },
    "describe": {
        "absolute path": {
            "path": "<work>/out/result.parquet",
            "rows": 5,
            "columns": ["i", "third", "gap"],
            "file_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "content_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "verified": True,
        },
        "relative path": {
            "path": "out/result.parquet",
            "rows": 0,
            "columns": [],
            "file_sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "content_sha256": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
            "verified": True,
        },
        "unicode names": {
            "path": "<work>/résumé.parquet",
            "rows": 1,
            "columns": ["ünï", "名前"],
            "file_sha256": "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            "content_sha256": "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            "verified": True,
        },
    },
    "export steps": {
        "exports": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 3,
                "columns": ["a", "b"],
                "file_sha256": "a0de47b54593a66aec8605265416941496367d49d9bb17769c78d08e9d7c4a87",
                "content_sha256": (
                    "44e5dda89b8708adc3eae3d5b39c08d872696cc4d086a899001a772fc76a57b4"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "parameters as a list": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', [1, 'x'])",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "no parameters": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', ())",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "no rows": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 0,
                "columns": ["a", "b"],
                "file_sha256": "43826c22f79915ecdba41ef9d2a59325bcf9d27d5dcc1a9867a6128e4291f1b6",
                "content_sha256": (
                    "3e0529f999136e8e7bdef5bbb813a664e06d0b8a3efc5691d67205616b2c8dd0"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "no columns": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 0,
                "columns": [],
                "file_sha256": "cd852cea78b57cc39ae99a21f310f1bfa6d60740d61b229c1c7af7e556978f37",
                "content_sha256": (
                    "37517e5f3dc66819f61f5a7bb8ace1921282415f10551d2defa5c3eb0985b570"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "rows in another order": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 3,
                "columns": ["a", "b"],
                "file_sha256": "159f6a2a02a2eeebe0664972c40822f1bf3fce70a7b86f94b7663564a4faeb40",
                "content_sha256": (
                    "44e5dda89b8708adc3eae3d5b39c08d872696cc4d086a899001a772fc76a57b4"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "nested target": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/x/y/z/.result.parquet.partial)",
                "read_table(<work>/x/y/z/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/x/y/z/result.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["x/", "x/y/", "x/y/z/", "x/y/z/result.parquet"],
            "target is the file digested": True,
        },
        "target in an existing directory": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/.result.parquet.partial)",
                "read_table(<work>/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/result.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["result.parquet"],
            "target is the file digested": True,
        },
        "relative target": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(out/.result.parquet.partial)",
                "read_table(out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "out/result.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "temporary name 0": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.partial)",
                "read_table(<work>/out/.result.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result"],
            "target is the file digested": True,
        },
        "temporary name 1": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/..hidden.parquet.partial)",
                "read_table(<work>/out/..hidden.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/.hidden.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/.hidden.parquet"],
            "target is the file digested": True,
        },
        "temporary name 2": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.with space.parquet.partial)",
                "read_table(<work>/out/.with space.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/with space.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/with space.parquet"],
            "target is the file digested": True,
        },
        "temporary name 3": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.ünï.parquet.partial)",
                "read_table(<work>/out/.ünï.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/ünï.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/ünï.parquet"],
            "target is the file digested": True,
        },
        "temporary name 4": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.a.b.c.partial)",
                "read_table(<work>/out/.a.b.c.partial)",
            ],
            "outcome": {
                "path": "<work>/out/a.b.c",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/a.b.c"],
            "target is the file digested": True,
        },
        "target exists": {
            "calls": [],
            "outcome": (
                "raised ExportError: The Parquet target already exists; it is never overwritten."
            ),
            "files": ["out/", "out/result.parquet"],
        },
        "target is a directory": {
            "calls": [],
            "outcome": (
                "raised ExportError: The Parquet target already exists; it is never overwritten."
            ),
            "files": ["out/", "out/result.parquet/"],
        },
        "duplicate column names": {
            "calls": ["import_module('pyarrow.parquet')", "engine.arrow('SELECT 1', (5,))"],
            "outcome": "raised ExportError: Result columns must have distinct names.",
            "files": [],
        },
        "non-finite number": {
            "calls": ["import_module('pyarrow.parquet')", "engine.arrow('SELECT 1', (5,))"],
            "outcome": "raised PublicationError: A non-finite number cannot be published.",
            "files": [],
        },
        "infinite number": {
            "calls": ["import_module('pyarrow.parquet')", "engine.arrow('SELECT 1', (5,))"],
            "outcome": "raised PublicationError: A non-finite number cannot be published.",
            "files": [],
        },
        "unsupported value": {
            "calls": ["import_module('pyarrow.parquet')", "engine.arrow('SELECT 1', (5,))"],
            "outcome": "raised PublicationError: Unsupported value type list.",
            "files": [],
        },
        "schema differs on reading back": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": (
                "raised ExportError: The Parquet file read back differs from the query result."
            ),
            "files": ["out/"],
        },
        "content differs on reading back": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": (
                "raised ExportError: The Parquet file read back differs from the query result."
            ),
            "files": ["out/"],
        },
        "columns differ on reading back": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": (
                "raised ExportError: The Parquet file read back differs from the query result."
            ),
            "files": ["out/"],
        },
        "duplicate columns on reading back": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": "raised ExportError: Result columns must have distinct names.",
            "files": ["out/"],
        },
        "write fails": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": "raised ExportError: The Parquet file could not be written. (from None)",
            "files": ["out/"],
        },
        "write is refused": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": "raised ExportError: The Parquet file could not be written. (from None)",
            "files": ["out/"],
        },
        "write fails otherwise": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": "raised ValueError: unsupported",
            "files": ["out/"],
        },
        "read fails": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": "raised ExportError: The Parquet file could not be written. (from None)",
            "files": ["out/"],
        },
        "read fails otherwise": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": "raised RuntimeError: corrupt",
            "files": ["out/"],
        },
        "target appears as a file during the write": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 1,
                "columns": ["a"],
                "file_sha256": "5121f1f695d3ef8136ca0b1883f6a325044cadbd23dcf2c37ad65d8c016d6688",
                "content_sha256": (
                    "2e57ab8913d7a33d20002176fc4b46cb53ab4fdb2c50a85b7fda0c99fea205cc"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
        },
        "target appears as a directory during the write": {
            "calls": [
                "import_module('pyarrow.parquet')",
                "engine.arrow('SELECT 1', (5,))",
                "write_table(<work>/out/.result.parquet.partial)",
                "read_table(<work>/out/.result.parquet.partial)",
            ],
            "outcome": "raised ExportError: The Parquet file could not be written. (from None)",
            "files": ["out/", "out/result.parquet/", "out/result.parquet/inner/"],
        },
        "pyarrow is missing": {
            "calls": ["import_module('pyarrow.parquet')"],
            "outcome": "raised ModuleNotFoundError: No module named 'pyarrow.parquet'",
            "files": [],
        },
        "the engine fails": {
            "calls": ["import_module('pyarrow.parquet')", "engine.arrow('SELECT 1', (5,))"],
            "outcome": "raised RuntimeError: query failed",
            "files": [],
        },
        "the parent is a file": {
            "calls": ["import_module('pyarrow.parquet')", "engine.arrow('SELECT 1', (5,))"],
            "outcome": "raised FileExistsError",
            "files": ["file"],
        },
    },
    "pyarrow exports": {
        "integers": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 2,
                "columns": ["int8", "int64", "uint32"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "344c6aa984807231fbcef1316abd750a933ad00e6962afc926a12b4d8b7dae37"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "d4d1fb91561b304fce10e7e0b777f234809bbd2894d9239346d92ad411d3704e",
                "bytes": 1016,
            },
        },
        "floats": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 2,
                "columns": ["float32", "float64"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "270eeae6392063e3906c8434b0a2551cb8e06b049eb78f4ba250249deb572d5c"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "bdec1204da88e114a3b45cc919d33e400959843670eb442968a590e74c2b6ff3",
                "bytes": 759,
            },
        },
        "strings and nulls": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 3,
                "columns": ["text", "large", "flag", "nothing"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "871978b3fcd1dd610810bd4743d2e674f476cde0dee6df422a8aff9f086c5a21"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "b4bc3b5ab4fac17236676d384a7f67d0515292bcfda2a359f6edc5242987534b",
                "bytes": 1028,
            },
        },
        "dates and times": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 1,
                "columns": ["day", "moment", "nanos"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "21bc980542972ae7d15bc1682a226febaaf39b897629ee295a18d5d5faa0c1b7"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "4f7440f30423eada6fbfdd5a71afa33134ff1b447eca35845599d40722f80dd7",
                "bytes": 1046,
            },
        },
        "decimals and bytes": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 1,
                "columns": ["amount", "payload"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "e1baa6c682b81a14aaabed0ff6afdf8283050d5a00210ce613911f3338bede9d"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "bc249184de5374d6c31da3d5fc178b89d2b355bf0847e4e3821a0fa28e757b8d",
                "bytes": 717,
            },
        },
        "no rows": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 0,
                "columns": ["a"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "92260ea0cbd70738c0bccba89c8dbf5881ec50d1a09891ea531aa254a783c9cd"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "cefc772363fbfb27594563d87c7d6a40c7c8f711a8ce8cb1fd2346a2552acaeb",
                "bytes": 335,
            },
        },
        "duplicate names": {
            "outcome": "raised ExportError: Result columns must have distinct names.",
            "files": [],
        },
        "not a number": {
            "outcome": "raised PublicationError: A non-finite number cannot be published.",
            "files": [],
        },
        "lists": {"outcome": "raised PublicationError: Unsupported value type list.", "files": []},
        "structs": {
            "outcome": "raised PublicationError: Unsupported value type dict.",
            "files": [],
        },
        "times of day": {
            "outcome": "raised PublicationError: Unsupported value type time.",
            "files": [],
        },
        "durations": {
            "outcome": "raised PublicationError: Unsupported value type timedelta.",
            "files": [],
        },
    },
    "duckdb exports": {
        "the lab's test query": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 5,
                "columns": ["i", "third", "gap"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "bb45e2dde27ec6fbb420ec02969172b904c85810c71a63ead5daf35b8728c4b8"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "86f29522c2a55cf0e590e5bb288226cad5a08b9d6edf4e13c84cc7bc8120ddf5",
                "bytes": 1002,
            },
        },
        "typed columns": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 1,
                "columns": ["tiny", "big", "text", "day", "moment", "amount", "flag", "gap"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "12517aae9d79fa065b9ebbadabdd1cc78e925996cdb3916cfed88f65633a3f21"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "9818758b7c9216f6f9dfa0b0abb06210f757d3ff69ba9b530ac281b1d7eb2b64",
                "bytes": 2165,
            },
        },
        "parameters": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 1,
                "columns": ["a", "b"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "b02598eaa16ac8fb0ac1314ba3af646586d6d97ca48f3b04e50ab264c01450c7"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "5a405bea5ec2d6b5d1c2bade57a607772196b31a08d7d32d8f7bcd1e1aaa7cfc",
                "bytes": 658,
            },
        },
        "no rows": {
            "outcome": {
                "path": "<work>/out/result.parquet",
                "rows": 0,
                "columns": ["i"],
                "file_sha256": "<file_sha256>",
                "content_sha256": (
                    "13cd3be402b6d1e8c7ded1ac08d9d6789c81d6951c9ffe08ab5bfd85e01f31ad"
                ),
                "verified": True,
            },
            "files": ["out/", "out/result.parquet"],
            "target is the file digested": True,
            "with DuckDB 2.0.1 and pyarrow 26.0.1": {
                "file_sha256": "d261e1daca537db8866fd8bfa2656c7366e04a78fa594b1880d7b68c21bbd949",
                "bytes": 335,
            },
        },
        "duplicate names": {
            "outcome": "raised ExportError: Result columns must have distinct names.",
            "files": [],
        },
        "not a number": {
            "outcome": "raised PublicationError: A non-finite number cannot be published.",
            "files": [],
        },
        "lists": {"outcome": "raised PublicationError: Unsupported value type list.", "files": []},
        "a MotherDuck reference": {
            "outcome": (
                "raised AnalyticalError: query failed under the local policy: the local policy "
                "refuses MotherDuck references."
            ),
            "files": [],
        },
        "the target exists": {
            "outcome": (
                "raised ExportError: The Parquet target already exists; it is never overwritten."
            ),
            "files": ["out/", "out/result.parquet"],
        },
    },
    "pinned sources": {
        "cache ons-pay.geography_year": {
            "type": "SourceTable",
            "dataset_id": "ons-pay.geography_year",
            "name": "geography_year",
            "columns": [
                ["geography", "VARCHAR"],
                ["pay_year", "INTEGER"],
                ["areas_total", "BIGINT"],
                ["areas_with_pay", "BIGINT"],
                ["areas_without_pay", "BIGINT"],
                ["min_area_weekly_pay_gbp", "DOUBLE"],
                ["median_area_weekly_pay_gbp", "DOUBLE"],
                ["max_area_weekly_pay_gbp", "DOUBLE"],
                ["source_sha256", "VARCHAR"],
                ["registry_commit", "VARCHAR"],
            ],
            "keys": ["geography", "pay_year"],
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "parquet_sha256": "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970",
            "rows": [
                (
                    "('Local Authority District', 2022, 2, 2, 0, 100.0, 150.0, 200.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2023, 1, 1, 0, 110.0, 110.0, 110.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2024, 2, 1, 1, 220.0, 220.0, 220.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2025, 1, 1, 0, 130.0, 130.0, 130.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Region', 2023, 1, 1, 0, 500.0, 500.0, 500.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
            ],
            "content_sha256": "66196485bb659097992fa3891d20eb2e472235133849d6855f04bf0fcea539fe",
            "size_bytes": 2427,
        },
        "cache ons-pay.local_authority_yoy": {
            "type": "SourceTable",
            "dataset_id": "ons-pay.local_authority_yoy",
            "name": "local_authority_yoy",
            "columns": [
                ["area_code", "VARCHAR"],
                ["area_name", "VARCHAR"],
                ["reference_date", "DATE"],
                ["pay_year", "INTEGER"],
                ["weekly_pay_gbp", "DOUBLE"],
                ["status_code", "VARCHAR"],
                ["previous_year", "INTEGER"],
                ["previous_weekly_pay_gbp", "DOUBLE"],
                ["yoy_nominal_pct", "DOUBLE"],
                ["source_sha256", "VARCHAR"],
                ["registry_commit", "VARCHAR"],
            ],
            "keys": ["area_code", "pay_year"],
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "parquet_sha256": "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d",
            "rows": [
                (
                    "('A001', 'Area A', datetime.date(2022, 4, 1), 2022, 100.0, None, None, "
                    "None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                    "c', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('A001', 'Area A', datetime.date(2023, 4, 1), 2023, 110.0, None, 2022, "
                    "100.0, 10.000000000000009, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf000"
                    "09e107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('A001', 'Area A', datetime.date(2024, 4, 1), 2024, None, 'x', 2023, 110.0, "
                    "None, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('A001', 'Area A', datetime.date(2025, 4, 1), 2025, 130.0, None, 2024, "
                    "None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                    "c', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('B001', 'Area B', datetime.date(2022, 4, 1), 2022, 200.0, None, None, "
                    "None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90f"
                    "c', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('B001', 'Area B', datetime.date(2024, 4, 1), 2024, 220.0, None, 2022, "
                    "200.0, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                    "fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
            ],
            "content_sha256": "0cb3501f27205055dddde08f2d9764db2aaf24b90999cc3bf0b132b1ef8efe8b",
            "size_bytes": 2601,
        },
        "cache ons-pay.observations": {
            "type": "SourceTable",
            "dataset_id": "ons-pay.observations",
            "name": "observations",
            "columns": [
                ["area_code", "VARCHAR"],
                ["area_name", "VARCHAR"],
                ["geography", "VARCHAR"],
                ["reference_date", "DATE"],
                ["pay_year", "INTEGER"],
                ["weekly_pay_gbp", "DOUBLE"],
                ["lci_95_gbp", "DOUBLE"],
                ["uci_95_gbp", "DOUBLE"],
                ["status_code", "VARCHAR"],
                ["notes", "VARCHAR"],
                ["source_sha256", "VARCHAR"],
                ["registry_commit", "VARCHAR"],
            ],
            "keys": ["area_code", "reference_date"],
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "parquet_sha256": "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec",
            "rows": [
                (
                    "('A001', 'Area A', 'Local Authority District', datetime.date(2022, 4, 1), "
                    "2022, 100.0, 90.0, 110.0, None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dc"
                    "cd1b29bf00009e107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('A001', 'Area A', 'Local Authority District', datetime.date(2023, 4, 1), "
                    "2023, 110.0, 100.0, 120.0, None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9d"
                    "ccd1b29bf00009e107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('A001', 'Area A', 'Local Authority District', datetime.date(2024, 4, 1), "
                    "2024, None, None, None, 'x', None, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1"
                    "b29bf00009e107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('A001', 'Area A', 'Local Authority District', datetime.date(2025, 4, 1), "
                    "2025, 130.0, 120.0, 140.0, None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9d"
                    "ccd1b29bf00009e107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('B001', 'Area B', 'Local Authority District', datetime.date(2022, 4, 1), "
                    "2022, 200.0, None, None, None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dcc"
                    "d1b29bf00009e107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('B001', 'Area B', 'Local Authority District', datetime.date(2024, 4, 1), "
                    "2024, 220.0, None, None, None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dcc"
                    "d1b29bf00009e107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('R001', 'Region A', 'Region', datetime.date(2023, 4, 1), 2023, 500.0, "
                    "None, None, None, None, '2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e"
                    "107a957df90fc', 'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
            ],
            "content_sha256": "478aa4f76070030af9820de0a63037f08d398bfc092f8a3bfa067d3e11c75865",
            "size_bytes": 2658,
        },
        "the resolver returns the same table": True,
        "r2": {
            "type": "SourceTable",
            "dataset_id": "ons-pay.geography_year",
            "name": "geography_year",
            "columns": [
                ["geography", "VARCHAR"],
                ["pay_year", "INTEGER"],
                ["areas_total", "BIGINT"],
                ["areas_with_pay", "BIGINT"],
                ["areas_without_pay", "BIGINT"],
                ["min_area_weekly_pay_gbp", "DOUBLE"],
                ["median_area_weekly_pay_gbp", "DOUBLE"],
                ["max_area_weekly_pay_gbp", "DOUBLE"],
                ["source_sha256", "VARCHAR"],
                ["registry_commit", "VARCHAR"],
            ],
            "keys": ["geography", "pay_year"],
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "parquet_sha256": "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970",
            "rows": [
                (
                    "('Local Authority District', 2022, 2, 2, 0, 100.0, 150.0, 200.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2023, 1, 1, 0, 110.0, 110.0, 110.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2024, 2, 1, 1, 220.0, 220.0, 220.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2025, 1, 1, 0, 130.0, 130.0, 130.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Region', 2023, 1, 1, 0, 500.0, 500.0, 500.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
            ],
            "content_sha256": "66196485bb659097992fa3891d20eb2e472235133849d6855f04bf0fcea539fe",
            "size_bytes": 2427,
        },
        "r2 storage": [
            {
                "role": "curated-read",
                "options": ["environ", "root"],
                "environ": [
                    "DPL_CURATED_BUCKET",
                    "DPL_CURATED_ENDPOINT",
                    "DPL_CURATED_READ_ACCESS_KEY_ID",
                    "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                ],
                "root": None,
                "describe": {
                    "role": "curated-read",
                    "provider": "cloudflare-r2",
                    "bucket": "example-bucket",
                    "key_prefix": "research/curated",
                    "endpoint": "https://***.r2.cloudflarestorage.com",
                    "writes": False,
                    "credential_names": [
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "least_privilege": True,
                    "legacy_settings": [],
                    "sources": {
                        "bucket": "DPL_CURATED_BUCKET (process environment)",
                        "credentials": "DPL_CURATED_READ_ACCESS_KEY_ID (process environment)",
                        "endpoint": "DPL_CURATED_ENDPOINT (process environment)",
                    },
                },
            },
            "open()",
        ],
        "r2 cache": [
            "catalog/",
            "catalog/v1/",
            "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
            "parquet/",
            "parquet/v1/",
            "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet",
        ],
        "r2 root": {
            "type": "SourceTable",
            "dataset_id": "ons-pay.geography_year",
            "name": "geography_year",
            "columns": [
                ["geography", "VARCHAR"],
                ["pay_year", "INTEGER"],
                ["areas_total", "BIGINT"],
                ["areas_with_pay", "BIGINT"],
                ["areas_without_pay", "BIGINT"],
                ["min_area_weekly_pay_gbp", "DOUBLE"],
                ["median_area_weekly_pay_gbp", "DOUBLE"],
                ["max_area_weekly_pay_gbp", "DOUBLE"],
                ["source_sha256", "VARCHAR"],
                ["registry_commit", "VARCHAR"],
            ],
            "keys": ["geography", "pay_year"],
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "parquet_sha256": "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970",
            "rows": [
                (
                    "('Local Authority District', 2022, 2, 2, 0, 100.0, 150.0, 200.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2023, 1, 1, 0, 110.0, 110.0, 110.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2024, 2, 1, 1, 220.0, 220.0, 220.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2025, 1, 1, 0, 130.0, 130.0, 130.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Region', 2023, 1, 1, 0, 500.0, 500.0, 500.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
            ],
            "content_sha256": "66196485bb659097992fa3891d20eb2e472235133849d6855f04bf0fcea539fe",
            "size_bytes": 2427,
        },
        "r2 root storage": [
            {
                "role": "curated-read",
                "options": ["environ", "root"],
                "environ": [
                    "DPL_CURATED_BUCKET",
                    "DPL_CURATED_ENDPOINT",
                    "DPL_CURATED_READ_ACCESS_KEY_ID",
                    "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                ],
                "root": "<root>",
                "describe": {
                    "role": "curated-read",
                    "provider": "cloudflare-r2",
                    "bucket": "example-bucket",
                    "key_prefix": "research/curated",
                    "endpoint": "https://***.r2.cloudflarestorage.com",
                    "writes": False,
                    "credential_names": [
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "least_privilege": True,
                    "legacy_settings": [],
                    "sources": {
                        "bucket": "DPL_CURATED_BUCKET (process environment)",
                        "credentials": "DPL_CURATED_READ_ACCESS_KEY_ID (process environment)",
                        "endpoint": "DPL_CURATED_ENDPOINT (process environment)",
                    },
                },
            },
            "open()",
        ],
        "cache after r2": {
            "type": "SourceTable",
            "dataset_id": "ons-pay.geography_year",
            "name": "geography_year",
            "columns": [
                ["geography", "VARCHAR"],
                ["pay_year", "INTEGER"],
                ["areas_total", "BIGINT"],
                ["areas_with_pay", "BIGINT"],
                ["areas_without_pay", "BIGINT"],
                ["min_area_weekly_pay_gbp", "DOUBLE"],
                ["median_area_weekly_pay_gbp", "DOUBLE"],
                ["max_area_weekly_pay_gbp", "DOUBLE"],
                ["source_sha256", "VARCHAR"],
                ["registry_commit", "VARCHAR"],
            ],
            "keys": ["geography", "pay_year"],
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "parquet_sha256": "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970",
            "rows": [
                (
                    "('Local Authority District', 2022, 2, 2, 0, 100.0, 150.0, 200.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2023, 1, 1, 0, 110.0, 110.0, 110.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2024, 2, 1, 1, 220.0, 220.0, 220.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Local Authority District', 2025, 1, 1, 0, 130.0, 130.0, 130.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
                (
                    "('Region', 2023, 1, 1, 0, 500.0, 500.0, 500.0, "
                    "'2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc', "
                    "'dce77fb3c85cd22f59a928729209dc039aabf164')"
                ),
            ],
            "content_sha256": "66196485bb659097992fa3891d20eb2e472235133849d6855f04bf0fcea539fe",
            "size_bytes": 2427,
        },
        "contract columns differ source_from_catalog": (
            "raised PublicationError: Parquet columns differ from the table contract."
        ),
        "contract columns differ resolve_pinned_source": (
            "raised PublicationError: Parquet columns differ from the table contract."
        ),
        "contract columns reordered source_from_catalog": (
            "raised PublicationError: Parquet columns differ from the table contract."
        ),
        "contract columns reordered resolve_pinned_source": (
            "raised PublicationError: Parquet columns differ from the table contract."
        ),
        "contract row count differs source_from_catalog": (
            "raised PublicationError: Parquet row count differs from the catalogue."
        ),
        "contract row count differs resolve_pinned_source": (
            "raised PublicationError: Parquet row count differs from the catalogue."
        ),
        "contract non-finite number source_from_catalog": (
            "raised PublicationError: A non-finite number cannot be published."
        ),
        "contract non-finite number resolve_pinned_source": (
            "raised PublicationError: A non-finite number cannot be published."
        ),
    },
    "stand-in sources": {
        "name 'observations'": {
            "type": "SourceTable",
            "dataset_id": "example-family.observations",
            "name": "observations",
            "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
            "keys": ["year"],
            "catalog_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "parquet_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "rows": ["(2020, 1.5)", "(2021, None)"],
            "content_sha256": "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226",
            "size_bytes": 4096,
        },
        "name 'Weekly-Pay'": {
            "type": "SourceTable",
            "dataset_id": "example-family.observations",
            "name": "weekly_pay",
            "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
            "keys": ["year"],
            "catalog_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "parquet_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "rows": ["(2020, 1.5)", "(2021, None)"],
            "content_sha256": "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226",
            "size_bytes": 4096,
        },
        "name 'weekly-pay-2024'": {
            "type": "SourceTable",
            "dataset_id": "example-family.observations",
            "name": "weekly_pay_2024",
            "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
            "keys": ["year"],
            "catalog_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "parquet_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "rows": ["(2020, 1.5)", "(2021, None)"],
            "content_sha256": "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226",
            "size_bytes": 4096,
        },
        "name 'UPPER'": {
            "type": "SourceTable",
            "dataset_id": "example-family.observations",
            "name": "upper",
            "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
            "keys": ["year"],
            "catalog_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "parquet_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "rows": ["(2020, 1.5)", "(2021, None)"],
            "content_sha256": "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226",
            "size_bytes": 4096,
        },
        "name 'MiXeD-Case_name'": {
            "type": "SourceTable",
            "dataset_id": "example-family.observations",
            "name": "mixed_case_name",
            "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
            "keys": ["year"],
            "catalog_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "parquet_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "rows": ["(2020, 1.5)", "(2021, None)"],
            "content_sha256": "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226",
            "size_bytes": 4096,
        },
        "name 'a--b'": {
            "type": "SourceTable",
            "dataset_id": "example-family.observations",
            "name": "a__b",
            "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
            "keys": ["year"],
            "catalog_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "parquet_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "rows": ["(2020, 1.5)", "(2021, None)"],
            "content_sha256": "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226",
            "size_bytes": 4096,
        },
        "name '-leading'": "raised PublicationError: Invalid dataset identifier or table name.",
        "name '9-lives'": "raised PublicationError: Invalid dataset identifier or table name.",
        "name 'with space'": "raised PublicationError: Invalid dataset identifier or table name.",
        "name 'ünï-code'": "raised PublicationError: Invalid dataset identifier or table name.",
        "name 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'": {
            "type": "SourceTable",
            "dataset_id": "example-family.observations",
            "name": "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
            "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
            "keys": ["year"],
            "catalog_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "parquet_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "rows": ["(2020, 1.5)", "(2021, None)"],
            "content_sha256": "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226",
            "size_bytes": 4096,
        },
        "name 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'": (
            "raised PublicationError: Invalid dataset identifier or table name."
        ),
        "name ''": "raised PublicationError: Invalid dataset identifier or table name.",
        "cache calls": {
            "outcome": {
                "type": "SourceTable",
                "dataset_id": "example-family.observations",
                "name": "observations",
                "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
                "keys": ["year"],
                "catalog_sha256": (
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                ),
                "parquet_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "rows": ["(2020, 1.5)", "(2021, None)"],
                "content_sha256": (
                    "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                ),
                "size_bytes": 4096,
            },
            "calls": [
                {"catalogue": "<work>/cache", "store": "None"},
                {
                    "load": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ]
                },
                {"columns": []},
                {
                    "read_parquet_rows": [
                        "<work>/cache/table.parquet",
                        [["year", "INTEGER"], ["value", "DOUBLE"]],
                        2,
                    ]
                },
            ],
        },
        "r2 calls": {
            "outcome": {
                "type": "SourceTable",
                "dataset_id": "example-family.observations",
                "name": "observations",
                "columns": [["year", "INTEGER"], ["value", "DOUBLE"]],
                "keys": ["year"],
                "catalog_sha256": (
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                ),
                "parquet_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "rows": ["(2020, 1.5)", "(2021, None)"],
                "content_sha256": (
                    "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                ),
                "size_bytes": 4096,
            },
            "calls": [
                {"resolve_object_store": "curated-read", "options": ["environ", "root"]},
                {"catalogue": "<work>/cache", "store": "opened"},
                {
                    "load": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ]
                },
                {"columns": []},
                {
                    "read_parquet_rows": [
                        "<work>/cache/table.parquet",
                        [["year", "INTEGER"], ["value", "DOUBLE"]],
                        2,
                    ]
                },
            ],
        },
        "no keys": "raised PublicationError: Keys must be a non-empty subset of distinct columns.",
        "unknown key": (
            "raised PublicationError: Keys must be a non-empty subset of distinct columns."
        ),
    },
    "refusals": {
        "backend s3 source_from_catalog": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend s3 resolve_pinned_source": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend R2 source_from_catalog": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend R2 resolve_pinned_source": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend empty source_from_catalog": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend empty resolve_pinned_source": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend with a space source_from_catalog": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend with a space resolve_pinned_source": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend before the pin source_from_catalog": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "backend before the pin resolve_pinned_source": (
            "raised PublicationError: The source backend must be cache or r2."
        ),
        "dataset upper case source_from_catalog": (
            "raised ResearchDataError: Invalid analytical dataset ID."
        ),
        "dataset upper case resolve_pinned_source": (
            "raised PublicationError: Invalid analytical dataset ID. (from ResearchDataError: "
            "Invalid analytical dataset ID.)"
        ),
        "dataset without a table source_from_catalog": (
            "raised ResearchDataError: Invalid analytical dataset ID."
        ),
        "dataset without a table resolve_pinned_source": (
            "raised PublicationError: Invalid analytical dataset ID. (from ResearchDataError: "
            "Invalid analytical dataset ID.)"
        ),
        "dataset with two dots source_from_catalog": (
            "raised ResearchDataError: Invalid analytical dataset ID."
        ),
        "dataset with two dots resolve_pinned_source": (
            "raised PublicationError: Invalid analytical dataset ID. (from ResearchDataError: "
            "Invalid analytical dataset ID.)"
        ),
        "dataset table with a dash source_from_catalog": (
            "raised ResearchDataError: Invalid analytical dataset ID."
        ),
        "dataset table with a dash resolve_pinned_source": (
            "raised PublicationError: Invalid analytical dataset ID. (from ResearchDataError: "
            "Invalid analytical dataset ID.)"
        ),
        "catalogue latest source_from_catalog": (
            "raised ResearchDataError: Expected a complete SHA-256."
        ),
        "catalogue latest resolve_pinned_source": (
            "raised PublicationError: Expected a complete SHA-256. (from ResearchDataError: "
            "Expected a complete SHA-256.)"
        ),
        "catalogue upper case source_from_catalog": (
            "raised ResearchDataError: Expected a complete SHA-256."
        ),
        "catalogue upper case resolve_pinned_source": (
            "raised PublicationError: Expected a complete SHA-256. (from ResearchDataError: "
            "Expected a complete SHA-256.)"
        ),
        "catalogue too short source_from_catalog": (
            "raised ResearchDataError: Expected a complete SHA-256."
        ),
        "catalogue too short resolve_pinned_source": (
            "raised PublicationError: Expected a complete SHA-256. (from ResearchDataError: "
            "Expected a complete SHA-256.)"
        ),
        "catalogue too long source_from_catalog": (
            "raised ResearchDataError: Expected a complete SHA-256."
        ),
        "catalogue too long resolve_pinned_source": (
            "raised PublicationError: Expected a complete SHA-256. (from ResearchDataError: "
            "Expected a complete SHA-256.)"
        ),
        "parquet latest source_from_catalog": (
            "raised ResearchDataError: Expected a complete SHA-256."
        ),
        "parquet latest resolve_pinned_source": (
            "raised PublicationError: Expected a complete SHA-256. (from ResearchDataError: "
            "Expected a complete SHA-256.)"
        ),
        "parquet empty source_from_catalog": (
            "raised ResearchDataError: Expected a complete SHA-256."
        ),
        "parquet empty resolve_pinned_source": (
            "raised PublicationError: Expected a complete SHA-256. (from ResearchDataError: "
            "Expected a complete SHA-256.)"
        ),
        "unknown gdp-resilience table source_from_catalog": (
            "raised ResearchDataError: Unknown static analytical dataset."
        ),
        "unknown gdp-resilience table resolve_pinned_source": (
            "raised PublicationError: Unknown static analytical dataset. (from "
            "ResearchDataError: Unknown static analytical dataset.)"
        ),
        "unknown ons-pay table source_from_catalog": (
            "raised ResearchDataError: Unknown static analytical dataset."
        ),
        "unknown ons-pay table resolve_pinned_source": (
            "raised PublicationError: Unknown static analytical dataset. (from "
            "ResearchDataError: Unknown static analytical dataset.)"
        ),
        "catalogue not cached source_from_catalog": (
            "raised ResearchDataError: Pinned catalogue is not in the offline cache."
        ),
        "catalogue not cached resolve_pinned_source": (
            "raised PublicationError: Pinned catalogue is not in the offline cache. (from "
            "ResearchDataError: Pinned catalogue is not in the offline cache.)"
        ),
        "generic catalogue not cached source_from_catalog": (
            "raised ResearchDataError: Pinned catalogue is not in the offline cache."
        ),
        "generic catalogue not cached resolve_pinned_source": (
            "raised PublicationError: Pinned catalogue is not in the offline cache. (from "
            "ResearchDataError: Pinned catalogue is not in the offline cache.)"
        ),
        "v1 catalogue read as generic source_from_catalog": (
            "raised ResearchDataError: Pinned catalogue is not in the offline cache."
        ),
        "v1 catalogue read as generic resolve_pinned_source": (
            "raised PublicationError: Pinned catalogue is not in the offline cache. (from "
            "ResearchDataError: Pinned catalogue is not in the offline cache.)"
        ),
        "dataset not in the catalogue source_from_catalog": (
            "raised ResearchDataError: Article pin differs from the exact catalogue."
        ),
        "dataset not in the catalogue resolve_pinned_source": (
            "raised PublicationError: Article pin differs from the exact catalogue. (from "
            "ResearchDataError: Article pin differs from the exact catalogue.)"
        ),
        "parquet not in the catalogue source_from_catalog": (
            "raised ResearchDataError: Article pin differs from the exact catalogue."
        ),
        "parquet not in the catalogue resolve_pinned_source": (
            "raised PublicationError: Article pin differs from the exact catalogue. (from "
            "ResearchDataError: Article pin differs from the exact catalogue.)"
        ),
        "table not cached source_from_catalog": (
            "raised ResearchDataError: Pinned table is not in the offline cache."
        ),
        "table not cached resolve_pinned_source": (
            "raised PublicationError: Pinned table is not in the offline cache. (from "
            "ResearchDataError: Pinned table is not in the offline cache.)"
        ),
        "table changed source_from_catalog": (
            "raised ResearchDataError: Parquet checksum or size differs from the selected version."
        ),
        "table changed resolve_pinned_source": (
            "raised PublicationError: Parquet checksum or size differs from the selected "
            "version. (from ResearchDataError: Parquet checksum or size differs from the "
            "selected version.)"
        ),
        "table longer source_from_catalog": (
            "raised ResearchDataError: File exceeds the configured byte budget."
        ),
        "table longer resolve_pinned_source": (
            "raised PublicationError: File exceeds the configured byte budget. (from "
            "ResearchDataError: File exceeds the configured byte budget.)"
        ),
        "table shorter source_from_catalog": (
            "raised ResearchDataError: Parquet checksum or size differs from the selected version."
        ),
        "table shorter resolve_pinned_source": (
            "raised PublicationError: Parquet checksum or size differs from the selected "
            "version. (from ResearchDataError: Parquet checksum or size differs from the "
            "selected version.)"
        ),
        "catalogue changed source_from_catalog": (
            "raised ResearchDataError: Catalogue checksum or byte budget differs."
        ),
        "catalogue changed resolve_pinned_source": (
            "raised PublicationError: Catalogue checksum or byte budget differs. (from "
            "ResearchDataError: Catalogue checksum or byte budget differs.)"
        ),
        "r2 pin before settings source_from_catalog": (
            "raised ResearchDataError: Invalid analytical dataset ID."
        ),
        "r2 pin before settings resolve_pinned_source": (
            "raised PublicationError: Invalid analytical dataset ID. (from ResearchDataError: "
            "Invalid analytical dataset ID.)"
        ),
        "r2 without settings source_from_catalog": (
            "raised ConfigurationError: Object storage role curated-read is not usable."
        ),
        "r2 without settings resolve_pinned_source": (
            "raised ConfigurationError: Object storage role curated-read is not usable."
        ),
        "caches after the refusals": {
            "empty": [],
            "catalogue only": [
                "catalog/",
                "catalog/v1/",
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
            ],
        },
    },
    "resolver arguments": {
        "returns": {
            "outcome": ["table", 1],
            "calls": [
                {
                    "args": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ],
                    "kwargs": {
                        "backend": "r2",
                        "cache_root": "<work>/cache",
                        "environ": None,
                        "root": None,
                    },
                }
            ],
        },
        "catalogue refusal": {
            "outcome": (
                "raised PublicationError: Refused by the catalogue. (from ResearchDataError: "
                "Refused by the catalogue.)"
            ),
            "calls": [
                {
                    "args": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ],
                    "kwargs": {
                        "backend": "r2",
                        "cache_root": "<work>/cache",
                        "environ": None,
                        "root": None,
                    },
                }
            ],
        },
        "empty catalogue refusal": {
            "outcome": "raised PublicationError:  (from ResearchDataError: )",
            "calls": [
                {
                    "args": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ],
                    "kwargs": {
                        "backend": "r2",
                        "cache_root": "<work>/cache",
                        "environ": None,
                        "root": None,
                    },
                }
            ],
        },
        "catalogue refusal subclass": {
            "outcome": "raised PublicationError: A subclass. (from Refusal: A subclass.)",
            "calls": [
                {
                    "args": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ],
                    "kwargs": {
                        "backend": "r2",
                        "cache_root": "<work>/cache",
                        "environ": None,
                        "root": None,
                    },
                }
            ],
        },
        "publication error": {
            "outcome": "raised PublicationError: Not published.",
            "calls": [
                {
                    "args": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ],
                    "kwargs": {
                        "backend": "r2",
                        "cache_root": "<work>/cache",
                        "environ": None,
                        "root": None,
                    },
                }
            ],
        },
        "value error": {
            "outcome": "raised ValueError: Not a catalogue refusal.",
            "calls": [
                {
                    "args": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ],
                    "kwargs": {
                        "backend": "r2",
                        "cache_root": "<work>/cache",
                        "environ": None,
                        "root": None,
                    },
                }
            ],
        },
        "missing settings": {
            "outcome": "raised ConfigurationError: Object storage role curated-read is not usable.",
            "calls": [
                {
                    "args": [
                        "example.observations",
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                        "0000000000000000000000000000000000000000000000000000000000000000",
                    ],
                    "kwargs": {
                        "backend": "r2",
                        "cache_root": "<work>/cache",
                        "environ": None,
                        "root": None,
                    },
                }
            ],
        },
        "with every option": [
            {
                "args": [
                    "example.observations",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "0000000000000000000000000000000000000000000000000000000000000000",
                ],
                "kwargs": {
                    "backend": "cache",
                    "cache_root": "<work>",
                    "environ": {"A": "1"},
                    "root": "<work>/root",
                },
            }
        ],
    },
}


SUBJECT = SimpleNamespace(
    export=export,
    source=source,
    engine=engine,
    tables=tables,
    parquet_rows=parquet_rows,
    LocalBlobStore=LocalBlobStore,
    fixtures=FIXTURES,
)
SCENARIOS = scenarios()
NEEDS = {
    "pyarrow exports": ("pyarrow",),
    "duckdb exports": ("duckdb", "pyarrow"),
    "pinned sources": ("pyarrow",),
}
"""The groups that run a real driver: pyarrow writes or reads Parquet, DuckDB runs queries."""
CASES = [(group, case) for group, cases in FROZEN.items() for case in cases]


def _version(name: str) -> str | None:
    try:
        return str(import_module(name).__version__)
    except ModuleNotFoundError:
        return None


def _without_parquet(value: Any) -> Any:
    """``value`` without the results under ``PARQUET``, which depend on the driver versions."""
    if isinstance(value, dict):
        return {key: _without_parquet(item) for key, item in value.items() if key != PARQUET}
    if isinstance(value, list):
        return [_without_parquet(item) for item in value]
    return value


def _same(observed: Any, expected: Any) -> None:
    assert observed == expected
    # Dictionary equality ignores order; report keys and listings must also keep it.
    assert json.dumps(observed, ensure_ascii=False) == json.dumps(expected, ensure_ascii=False)


@pytest.fixture(scope="module")
def observed(tmp_path_factory: pytest.TempPathFactory) -> Callable[[str], Any]:
    """Each scenario group's results, computed once for every comparison."""
    results: dict[str, Any] = {}

    def run(group: str) -> Any:
        for driver in NEEDS.get(group, ()):
            pytest.importorskip(driver)
        if group not in results:
            work = tmp_path_factory.mktemp(group.replace(" ", "-"))
            results[group] = _plain(SCENARIOS[group](SUBJECT, work))
        return results[group]

    return run


@pytest.mark.parametrize(("group", "case"), CASES)
def test_outcomes_are_frozen(group: str, case: str, observed: Callable[[str], Any]) -> None:
    _same(_without_parquet(observed(group)[case]), _without_parquet(FROZEN[group][case]))


@pytest.mark.parametrize("group", list(FROZEN))
def test_every_case_is_frozen_in_order(group: str, observed: Callable[[str], Any]) -> None:
    assert list(observed(group)) == list(FROZEN[group])


@pytest.mark.skipif(
    (_version("duckdb"), _version("pyarrow")) != ("2.0.1", "26.0.1"),
    reason="Parquet bytes depend on the driver versions; they were frozen with DuckDB 2.0.1 and "
    "pyarrow 26.0.1",
)
@pytest.mark.parametrize(
    ("group", "case"),
    [
        (group, case)
        for group, case in CASES
        if _without_parquet(FROZEN[group][case]) != FROZEN[group][case]
    ],
)
def test_parquet_digests_are_frozen_under_duckdb_2_0_1_and_pyarrow_26_0_1(
    group: str, case: str, observed: Callable[[str], Any]
) -> None:
    _same(observed(group)[case], FROZEN[group][case])


def test_every_scenario_group_is_frozen() -> None:
    assert list(SCENARIOS) == list(FROZEN)


def test_the_values_were_frozen_from_the_commit_the_provenance_names() -> None:
    provenance = (REPOSITORY / "PROVENANCE.md").read_text(encoding="utf-8")
    section = provenance.split("\n## L7: export and pinned source\n", 1)[1]
    assert f"`{SOURCE_COMMIT}`" in section
