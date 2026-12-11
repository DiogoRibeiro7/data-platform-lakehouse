"""Byte-equality of generic Silver curation with data-platform-lab.

A curated batch is identified by the SHA-256 of its manifest bytes, which record the registry
commit, the inventory, catalogue and recipe hashes, DuckDB's version and, for every table, its
schema, grain, row count, sources and the SHA-256 and size of its Parquet artifact. Recipe
validation and its messages, ``recipe_sha256``, the provider adapters and the rows they produce,
the SQL sent to DuckDB, the staging directories and the names of the files in them, the quality
gates, the receipt (its keys and their order), the content-addressed layout of the output, and the
curation command's plan JSON, output, exit statuses and messages must not change when the lab
starts importing these modules from here: existing batches, manifests and their consumers depend
on them. Every expected value below was computed by running the scenario code in this file
against the lab's own modules at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``,
with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14,
which agreed, and frozen here.

The bytes of a Parquet file depend on the DuckDB version that writes it, and so does every
manifest that records their digests. Those values are kept under the ``PARQUET`` key of each
case and compared only under DuckDB 2.0.1, the version of the lock and of the lab; elsewhere
they are shown by labels (``<parquet 0>``, ``<manifest>``). Everything else, including the
``canonical_sha256`` of every table read back, is compared with any DuckDB. The two binary
sources in ``tests/fixtures/curation`` were written once and are only read. All inputs are
neutral examples, and no settings file is read.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from dataclasses import fields
from datetime import date, datetime
from functools import partial
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any, BinaryIO

import pytest
from data_platform_core.tables import canonical_sha256

import data_platform_lakehouse
from data_platform_lakehouse.curation import cli, generic
from data_platform_lakehouse.raw import inventory, mirror

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
REPOSITORY = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "curation"


# Scenario code. It was run against the lab's curation/generic.py and curation/generic_cli.py,
# with the lab's research/inventory.py, research/raw.py and tables.py, at SOURCE_COMMIT to compute
# FROZEN, and the tests below run it, unchanged, against this package's modules. ``subject``
# names the modules under test, the fixture directory, the pilot recipe and the directory a
# script run puts on PYTHONPATH; ``work`` is an empty directory. The curation module's
# ``tempfile`` and ``import_module`` are replaced by a recorder that lists each temporary
# directory's files just before it is removed and logs every statement sent to DuckDB. Paths are
# shown by labels (<cache>, <output>, <stage>, <adapted N>) and digests of Parquet files and
# manifests too (<parquet N>, <manifest>); the values those labels stand for are kept under
# PARQUET. Every command gets an explicit environment, and the mirror is an in-memory stand-in.

COMMIT = "0123456789abcdef" * 2 + "01234567"
"""A registry commit: 40 lowercase hexadecimal digits."""
PARQUET = "with DuckDB 2.0.1"
"""The key of the results that depend on the bytes DuckDB writes: Parquet and what hashes it."""
COMMAND_ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0"}
"""argparse wraps its usage to the terminal's width, and Python 3.14 colours it on terminals."""
MIRROR_SETTINGS = {
    "DPL_MIRROR_BUCKET": "example-mirror",
    "DPL_MIRROR_ENDPOINT": f"https://{'0123456789abcdef' * 2}.r2.cloudflarestorage.com",
    "DPL_MIRROR_ACCESS_KEY_ID": "a" * 32,
    "DPL_MIRROR_SECRET_ACCESS_KEY": "b" * 64,
}
"""Shaped like the registry mirror's settings, as the role requires; none is real."""
_TEMPORARY = re.compile(r"tmp[a-z0-9_]{8}")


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
    return f"raised {type(error).__name__}: {error}"


def _outcome(function: Callable[[], Any]) -> Any:
    """What ``function`` returned, as plain data, or what it raised."""
    try:
        return _plain(function())
    except Exception as error:
        return _raised(error)


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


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


@contextmanager
def _environment(values: Mapping[str, str]) -> Iterator[None]:
    saved = {name: os.environ.get(name) for name in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


class _Labels:
    """Shows paths (as POSIX text) and digests by labels, longest first."""

    def __init__(self) -> None:
        self.names: dict[str, str] = {}

    def add(self, value: str, label: str) -> None:
        self.names.setdefault(value, label)

    def path(self, path: Path | str, label: str) -> None:
        self.add(Path(path).as_posix(), label)

    def shown(self, value: Any) -> Any:
        if isinstance(value, str):
            for name in sorted(self.names, key=len, reverse=True):
                value = value.replace(name, self.names[name])
            return value
        if isinstance(value, dict):
            return {self.shown(key): self.shown(item) for key, item in value.items()}
        if isinstance(value, list | tuple):
            return [self.shown(item) for item in value]
        return value


def _listing(root: Path) -> Any:
    """Every file below ``root``, relative, or a note that ``root`` does not exist."""
    if not root.exists():
        return "<absent>"
    return sorted(path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file())


def _sizes(root: Path) -> list[list[Any]]:
    return [[name, (root / name).stat().st_size] for name in _listing(root)]


class _Recorder:
    """Stands in for the curation module's ``tempfile`` and ``import_module``.

    Each temporary directory gets a label, and its files are listed just before it is removed
    (with their SHA-256, or their text for adapted JSON lines). DuckDB is the real module, behind
    a connection that logs every statement and its parameters (paths as POSIX text).
    """

    def __init__(self, labels: _Labels, output: Path) -> None:
        self.labels = labels
        self.output = output
        self.adapted = 0
        self.directories: list[dict[str, Any]] = []
        self.removed: list[Path] = []
        self.statements: list[Any] = []

    @contextmanager
    def TemporaryDirectory(self, **options: Any) -> Iterator[str]:
        with tempfile.TemporaryDirectory(**options) as name:
            directory = Path(name)
            inside = directory.parent == self.output
            label = "<stage>" if inside else f"<adapted {self.adapted}>"
            self.adapted += 0 if inside else 1
            self.labels.path(directory, label)
            system = str(directory.parent) == tempfile.gettempdir()
            record: dict[str, Any] = {
                "label": label,
                "options": {key: Path(value).as_posix() for key, value in options.items()},
                "parent": "<output>" if inside else "<system temporary>" if system else "<other>",
                "name": "tmp<random>" if _TEMPORARY.fullmatch(directory.name) else directory.name,
            }
            try:
                yield name
            finally:
                record["files"] = {
                    path.name: {"text": path.read_text(encoding="utf-8")}
                    if path.suffix == ".jsonl"
                    else {"sha256": _sha(path.read_bytes())}
                    for path in sorted(directory.iterdir())
                }
                self.directories.append(record)
                self.removed.append(directory)

    def import_module(self, name: str) -> Any:
        module = import_module(name)
        statements = self.statements

        class Connection:
            def __init__(self, real: Any) -> None:
                self.real = real

            def execute(self, query: str, parameters: list[object] | None = None) -> Any:
                shown = (
                    None if parameters is None else [Path(str(p)).as_posix() for p in parameters]
                )
                statements.append(query if shown is None else [query, shown])
                self.real.execute(query, parameters)
                return self

            def fetchone(self) -> Any:
                return self.real.fetchone()

            def fetchall(self) -> Any:
                return self.real.fetchall()

            def close(self) -> None:
                self.real.close()

        return SimpleNamespace(connect=lambda database: Connection(module.connect(database)))


def _col(name: str, kind: str, nullable: bool = False) -> dict[str, Any]:
    return {"name": name, "type": kind, "nullable": nullable}


def _model(
    dataset_id: str,
    sources: list[str],
    kind: str,
    columns: list[dict[str, Any]],
    grain: list[str],
    rows: int | None,
) -> dict[str, Any]:
    table: dict[str, Any] = {
        "dataset_id": dataset_id,
        "sources": sources,
        "format": kind,
        "columns": columns,
        "grain": grain,
    }
    if rows is not None:
        table["expected_rows"] = rows
    return table


def _recipe(tables: list[dict[str, Any]]) -> bytes:
    return json.dumps({"schema_version": 1, "tables": tables}).encode()


def _inventory(subject: Any, files: list[tuple[str, bytes]]) -> Any:
    """An inventory of ``(path, payload)`` files, as the lab's tests build one."""
    entries = tuple(
        subject.inventory.InventoryFile(
            path.split("/")[1], path, subject.mirror.RawPin(_sha(payload), len(payload))
        )
        for path, payload in files
    )
    return subject.inventory.Inventory(COMMIT, "b" * 64, "c" * 64, entries)


def _cached(cache: Path, payloads: list[bytes]) -> None:
    for payload in payloads:
        target = cache / "sha256" / _sha(payload)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)


def _engine_version() -> Any:
    connection = import_module("duckdb").connect(":memory:")
    try:
        return connection.execute("SELECT version()").fetchone()[0]
    finally:
        connection.close()


def _cell(value: Any) -> Any:
    if isinstance(value, datetime | date):
        return f"{type(value).__name__} {value.isoformat()}"
    return value


def _read_back(subject: Any, path: Path) -> dict[str, Any]:
    """A table as DuckDB reads it: its schema, its rows in file order and their canonical hash."""
    connection = import_module("duckdb").connect(":memory:")
    try:
        connection.execute("SET threads = 1")
        schema = connection.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)", [str(path)]
        ).fetchall()
        rows = connection.execute("SELECT * FROM read_parquet(?)", [str(path)]).fetchall()
    finally:
        connection.close()
    return {
        "schema": [[row[0], row[1]] for row in schema],
        "rows": [[_cell(value) for value in row] for row in rows],
        "canonical_sha256": subject.canonical_sha256([row[0] for row in schema], rows),
    }


def _portable(result: dict[str, Any], labels: _Labels) -> Any:
    """A receipt or manifest with its labels, Parquet sizes and DuckDB version shown as markers."""
    shown = dict(result)
    shown["tables"] = [
        {**table, "size_bytes": f"<size of parquet {index}>"}
        for index, table in enumerate(result["tables"])
    ]
    if "engine_version" in shown:
        shown["engine_version"] = "<SELECT version()>"
    return labels.shown(shown)


def _label_digests(labels: _Labels, result: dict[str, Any]) -> None:
    for index, table in enumerate(result["tables"]):
        labels.add(table["parquet_sha256"], f"<parquet {index}>")
    labels.add(result["manifest_sha256"], "<manifest>")


def _curation(subject: Any, work: Path, tables: list[tuple[Any, ...]]) -> dict[str, Any]:
    """Curate one batch into an empty output root, read every table back, then curate it again.

    Each table is ``(dataset_id, format, payloads, columns, grain, expected_rows)``; its sources
    are ``datasets/example/raw/<table>-<source>``, resolved from the offline cache.
    """
    labels = _Labels()
    cache, output = work / "cache", work / "silver"
    labels.path(cache, "<cache>")
    labels.path(output, "<output>")
    files: list[tuple[str, bytes]] = []
    models = []
    for number, (dataset_id, kind, payloads, columns, grain, rows) in enumerate(tables):
        paths = [f"datasets/example/raw/{number}-{index}" for index in range(len(payloads))]
        files.extend(zip(paths, payloads, strict=True))
        models.append(_model(dataset_id, paths, kind, columns, grain, rows))
    _cached(cache, [payload for _, payload in files])
    recipe = work / "recipe.json"
    recipe.write_bytes(_recipe(models))
    plan = subject.generic.read_plan(recipe, _inventory(subject, files))
    recorder = _Recorder(labels, output)
    with _swapped(subject.generic, tempfile=recorder, import_module=recorder.import_module):
        result = subject.generic.curate(plan, subject.mirror.RawResolver(cache), output)
    identity = result["manifest_sha256"]
    manifest_bytes = (output / result["manifest"]).read_bytes()
    manifest = json.loads(manifest_bytes)
    _label_digests(labels, result)
    listing = _listing(output)
    replay = subject.generic.curate(plan, subject.mirror.RawResolver(cache), output)
    return {
        "recipe_sha256": plan.recipe_sha256,
        "receipt": _portable(result, labels),
        "manifest": _portable(manifest, labels),
        "checks": {
            "the identity is the SHA-256 of the manifest bytes": _sha(manifest_bytes) == identity,
            "the manifest is sorted compact JSON and a newline": manifest_bytes
            == (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode(),
            "the receipt names the manifest": result["manifest"] == f"manifests/{identity}.json",
            "the receipt's tables are the manifest's": result["tables"] == manifest["tables"],
            "each artifact is named by its SHA-256 and has its size": all(
                table["artifact"] == f"parquet/{table['parquet_sha256']}.parquet"
                and _sha((output / table["artifact"]).read_bytes()) == table["parquet_sha256"]
                and (output / table["artifact"]).stat().st_size == table["size_bytes"]
                for table in result["tables"]
            ),
            "the engine version is DuckDB's version()": manifest["engine_version"]
            == _engine_version(),
            "every temporary directory is removed": not any(
                path.exists() for path in recorder.removed
            ),
            "a replay returns the same receipt": replay == result,
            "a replay writes nothing new": _listing(output) == listing,
        },
        "statements": labels.shown(recorder.statements),
        "temporary directories": labels.shown(recorder.directories),
        "output": labels.shown(listing),
        "tables": [_read_back(subject, output / table["artifact"]) for table in result["tables"]],
        PARQUET: {
            "manifest_sha256": identity,
            "manifest": manifest_bytes.decode("utf-8"),
            "output": _sizes(output),
        },
    }


# The inputs: the lab's test payloads for each format, two binary fixtures and typed examples.

OBSERVATIONS = [_col("year", "INTEGER"), _col("value", "DOUBLE", True)]
_OBSERVED = ("csv", OBSERVATIONS, ["year"], 2)
"""Format, columns, grain and expected rows of the lab's CSV test recipe."""
JSONSTAT_COLUMNS = [
    _col("geo", "VARCHAR"),
    _col("time", "INTEGER"),
    _col("value", "DOUBLE", True),
    _col("status", "VARCHAR", True),
]
WORLD_BANK_COLUMNS = [
    _col("indicator_id", "VARCHAR"),
    _col("indicator", "VARCHAR"),
    _col("country_id", "VARCHAR"),
    _col("country", "VARCHAR"),
    _col("countryiso3code", "VARCHAR"),
    _col("date", "INTEGER"),
    _col("value", "DOUBLE", True),
    _col("unit", "VARCHAR", True),
    _col("obs_status", "VARCHAR", True),
    _col("decimal", "INTEGER", True),
]
SDMX = (
    b"STRUCTURE,REF_AREA,Reference area,MEASURE,Measure,"
    b"TIME_PERIOD,Time period,OBS_VALUE,Observation value\n"
    b"DATAFLOW,PRT,Portugal,EMP,Employment rate,2024,,76.5,\n"
    b"DATAFLOW,PRT,Portugal,EMP,Employment rate,2025,,77.0,\n"
)
SDMX_COLUMNS = [
    _col("STRUCTURE", "VARCHAR"),
    _col("REF_AREA", "VARCHAR"),
    _col("MEASURE", "VARCHAR"),
    _col("TIME_PERIOD", "INTEGER"),
    _col("OBS_VALUE", "DOUBLE"),
]
SDMX_COUNT_COLUMNS = [
    _col("STRUCTURE", "VARCHAR"),
    _col("TIME_PERIOD", "INTEGER"),
    _col("OBS_VALUE", "BIGINT"),
]
TYPED_COLUMNS = [
    _col("id", "VARCHAR"),
    _col("count", "BIGINT"),
    _col("small", "INTEGER"),
    _col("ratio", "DOUBLE"),
    _col("flag", "BOOLEAN"),
    _col("day", "DATE"),
    _col("at", "TIMESTAMP"),
    _col("note", "VARCHAR", True),
]
TYPED = json.dumps(
    [
        {
            "id": "a",
            "count": 2**53 + 1,
            "small": -7,
            "ratio": 0.1,
            "flag": True,
            "day": "2024-02-29",
            "at": "2024-02-29 12:34:56.123456",
            "note": None,
        },
        {
            "id": "b",
            "count": 0,
            "small": 0,
            "ratio": -2.5e-10,
            "flag": False,
            "day": "1999-12-31",
            "at": "1999-12-31 23:59:59",
            "note": "\u00c9vora",
            "ignored": [1, 2],
        },
    ],
    ensure_ascii=False,
).encode("utf-8")


def _jsonstat(values: object, status: object) -> bytes:
    return json.dumps(
        {
            "version": "2.0",
            "class": "dataset",
            "id": ["geo", "time"],
            "size": [2, 2],
            "dimension": {
                "geo": {"category": {"index": {"PT": 0, "ES": 1}}},
                "time": {"category": {"index": ["2024", "2025"]}},
            },
            "value": values,
            "status": status,
        }
    ).encode()


def _world_bank(code: str, records: list[tuple[Any, Any]], pages: int = 1) -> bytes:
    body = [
        {
            "indicator": {"id": code, "value": f"Indicator {code}"},
            "country": {"id": "PT", "value": "Portugal"},
            "countryiso3code": "PRT",
            "date": date,
            "value": value,
            "unit": "",
            "obs_status": "",
            "decimal": 0,
        }
        for date, value in records
    ]
    header = {
        "page": 1,
        "pages": pages,
        "per_page": 20000,
        "total": len(body),
        "lastupdated": "2026-11-11",
    }
    return json.dumps([header, body]).encode()


def _sdmx_counts(value: str) -> bytes:
    return b"STRUCTURE,Structure,TIME_PERIOD,OBS_VALUE\nDATAFLOW,,2024," + value.encode() + b"\n"


def _inputs(subject: Any) -> dict[str, tuple[Any, ...]]:
    fixtures = Path(subject.fixtures)
    return {
        "csv": (
            "example.csv",
            "csv",
            [b"year,value\n2020,1.5\n", b"year,value\n2021,\n"],
            OBSERVATIONS,
            ["year"],
            2,
        ),
        "csv.gz": (
            "example.csv_gz",
            "csv.gz",
            [(fixtures / "observations.csv.gz").read_bytes()],
            OBSERVATIONS,
            ["year"],
            2,
        ),
        "parquet": (
            "example.parquet",
            "parquet",
            [(fixtures / "observations.parquet").read_bytes()],
            OBSERVATIONS,
            ["year"],
            2,
        ),
        "json": (
            "example.json",
            "json",
            [b'[{"year":2020,"value":1.5},{"year":2021,"value":null}]'],
            OBSERVATIONS,
            ["year"],
            2,
        ),
        "jsonl": (
            "example.jsonl",
            "jsonl",
            [b'{"year":2020,"value":1.5}\n{"year":2021,"value":null}\n'],
            OBSERVATIONS,
            ["year"],
            2,
        ),
        "jsonstat": (
            "example.jsonstat",
            "jsonstat",
            [_jsonstat({"0": 1.5, "1": 2.0, "3": 4.0}, {"1": "p", "2": ":"})],
            JSONSTAT_COLUMNS,
            ["geo", "time"],
            4,
        ),
        "worldbank-json": (
            "example.worldbank",
            "worldbank-json",
            [
                _world_bank("NY.GDP.MKTP.CN", [("2025", 3.0e11), ("2024", 2.9e11)]),
                _world_bank("SP.POP.TOTL", [("2025", None)]),
            ],
            WORLD_BANK_COLUMNS,
            ["indicator_id", "country_id", "date"],
            3,
        ),
        "sdmx-csv": (
            "example.sdmx",
            "sdmx-csv",
            [SDMX],
            SDMX_COLUMNS,
            ["REF_AREA", "MEASURE", "TIME_PERIOD"],
            2,
        ),
        "sdmx-csv, every digit of a BIGINT": (
            "example.sdmx_counts",
            "sdmx-csv",
            [_sdmx_counts(str(2**53 + 1))],
            SDMX_COUNT_COLUMNS,
            ["TIME_PERIOD"],
            1,
        ),
        "json, every type": ("example.typed", "json", [TYPED], TYPED_COLUMNS, ["id"], None),
    }


# Module constants and the shapes of the plan.


# Formats and Table fields added after the extraction; each has its own tests.
_ADDED = {"xlsx-flat", "ameco-zip", "ec-oil-bulletin-prices", "ec-oil-bulletin-rates"}
_ADDED_TABLE_FIELDS = {"sheet", "omit_rows_without"}


def constants(subject: Any, work: Path) -> dict[str, Any]:
    g = subject.generic
    # Compare the extracted lab interface; new XLSX support has its own tests.
    return {
        "ADAPTED_FORMATS": sorted(g.ADAPTED_FORMATS - _ADDED),
        "_FORMATS": sorted(g._FORMATS - _ADDED),
        "_TYPES": sorted(g._TYPES),
        "_MAX_RECIPE": g._MAX_RECIPE,
        "_MAX_ADAPTED": g._MAX_ADAPTED,
        "_WORLD_BANK_COLUMNS": list(g._WORLD_BANK_COLUMNS),
        "patterns": {
            name: getattr(g, name).pattern
            for name in ("_IDENTIFIER", "_SDMX_CODE", "_INTEGER_TEXT", "_POSITION_KEY", "_TABLE_ID")
        },
        "_ADAPTERS": {
            key: function.__name__ for key, function in g._ADAPTERS.items() if key not in _ADDED
        },
        "dataclasses": {
            cls.__name__: {
                "fields": [
                    field.name
                    for field in fields(cls)
                    if not (cls is g.Table and field.name in _ADDED_TABLE_FIELDS)
                ],
                "slots": [
                    name
                    for name in cls.__slots__
                    if not (cls is g.Table and name in _ADDED_TABLE_FIELDS)
                ],
                "frozen": cls.__dataclass_params__.frozen,
            }
            for cls in (g.Column, g.Table, g.Plan)
        },
        "CurationError": [cls.__name__ for cls in g.CurationError.__mro__],
        "_identifier": g._identifier("year"),
        "_schema": g._schema(
            g.Table(
                "example.observations",
                (),
                "csv",
                (g.Column("year", "INTEGER", False), g.Column("value", "DOUBLE", True)),
                ("year",),
                None,
            )
        ),
    }


def _columns(subject: Any, columns: list[dict[str, Any]]) -> tuple[Any, ...]:
    return tuple(
        subject.generic.Column(column["name"], column["type"], column["nullable"])
        for column in columns
    )


def _described(plan: Any, inventory: Any) -> dict[str, Any]:
    return {
        "the inventory is the one given": plan.inventory is inventory,
        "recipe_sha256": plan.recipe_sha256,
        "tables": [
            {
                "dataset_id": table.dataset_id,
                "sources": [source.path for source in table.sources],
                "sources are the inventory's files": all(
                    any(source is item for item in inventory.files) for source in table.sources
                ),
                "format": table.format,
                "columns": [
                    [column.name, column.kind, column.nullable] for column in table.columns
                ],
                "grain": list(table.grain),
                "expected_rows": table.expected_rows,
                "tuples": [type(table.sources).__name__, type(table.columns).__name__],
            }
            for table in plan.tables
        ],
    }


def _planned(subject: Any, work: Path, payload: bytes, inventory: Any) -> Any:
    recipe = work / "recipe.json"
    recipe.write_bytes(payload)
    return _outcome(lambda: _described(subject.generic.read_plan(recipe, inventory), inventory))


def plans(subject: Any, work: Path) -> dict[str, Any]:
    files = [(f"datasets/example/raw/{index}", bytes([65 + index])) for index in range(3)]
    inventory = _inventory(subject, files)
    first, second, third = (path for path, _ in files)
    lab_test = _model("example.observations", [first], "csv", OBSERVATIONS, ["year"], 2)
    every = [
        _model("example.csv", [first], "csv", OBSERVATIONS, ["year"], 2),
        _model("example.csv_gz", [second], "csv.gz", OBSERVATIONS, ["year"], None),
        _model("example.parquet", [third], "parquet", OBSERVATIONS, ["year"], 1),
        _model("example.json", [first, second], "json", TYPED_COLUMNS, ["id", "day"], 3),
        _model("example.jsonl", [second], "jsonl", TYPED_COLUMNS, ["at"], None),
        _model("example.jsonstat", [third], "jsonstat", JSONSTAT_COLUMNS, ["geo", "time"], 4),
        _model(
            "example.worldbank",
            [first],
            "worldbank-json",
            WORLD_BANK_COLUMNS,
            ["indicator_id", "date"],
            None,
        ),
        _model("example.sdmx", [second], "sdmx-csv", SDMX_COLUMNS, ["REF_AREA"], 5),
        _model(
            "example-2.sdmx_counts", [third], "sdmx-csv", SDMX_COUNT_COLUMNS, ["TIME_PERIOD"], 9
        ),
    ]
    cases: dict[str, Any] = {}
    cases["the lab's test recipe"] = _planned(subject, work, _recipe([lab_test]), inventory)
    indented = json.dumps({"schema_version": 1, "tables": [lab_test]}, indent=2).encode()
    cases["the same recipe, indented"] = _planned(subject, work, indented, inventory)
    cases["every format and type"] = _planned(subject, work, _recipe(every), inventory)
    cases["several sources, in recipe order"] = _planned(
        subject,
        work,
        _recipe([{**lab_test, "sources": [third, first, second]}]),
        inventory,
    )
    cases["expected rows null"] = _planned(
        subject, work, _recipe([{**lab_test, "expected_rows": None}]), inventory
    )
    cases["column names differing in case only from the grain"] = _planned(
        subject,
        work,
        _recipe([{**lab_test, "columns": [_col("year", "INTEGER"), _col("Value", "DOUBLE")]}]),
        inventory,
    )
    padded = _recipe([lab_test])
    cases["exactly 1 MiB"] = _planned(
        subject, work, padded + b" " * (subject.generic._MAX_RECIPE - len(padded)), inventory
    )
    cases["1 MiB and one byte"] = _planned(
        subject, work, padded + b" " * (subject.generic._MAX_RECIPE + 1 - len(padded)), inventory
    )
    pilot = Path(subject.pilot).read_bytes().replace(b"\r\n", b"\n")
    pilot_files = [
        (source, f"{source}\n".encode())
        for table in json.loads(pilot)["tables"]
        for source in table["sources"]
    ]
    cases["the pilot recipe (LF line endings)"] = _planned(
        subject, work, pilot, _inventory(subject, pilot_files)
    )
    missing = work / "missing.json"
    cases["a missing recipe file"] = _outcome(
        lambda: subject.generic.read_plan(missing, inventory)
    ).split(":")[0]
    return cases


ABSENT = object()


def _recipe_sha256(subject: Any, recipe: Path, inventory: Any) -> Any:
    return subject.generic.read_plan(recipe, inventory).recipe_sha256


def plan_refusals(subject: Any, work: Path) -> dict[str, Any]:
    files = [("datasets/example/raw/0", b"year,value\n2020,1\n")]
    inventory = _inventory(subject, files)
    base = _model("example.observations", [files[0][0]], "csv", OBSERVATIONS, ["year"], 2)

    def changed(**changes: Any) -> bytes:
        table = {**base, **changes}
        return _recipe([{key: value for key, value in table.items() if value is not ABSENT}])

    def document(value: Any) -> bytes:
        return json.dumps(value).encode()

    year, value = OBSERVATIONS
    recipes = {
        "not JSON": b"{",
        "not UTF-8": b'{"schema_version": 1, "tables": ["\xff"]}',
        "empty": b"",
        "a list": b"[]",
        "a UTF-8 byte order mark": b"\xef\xbb\xbf" + changed(),
        "schema version 2": document({"schema_version": 2, "tables": [base]}),
        "schema version true": document({"schema_version": True, "tables": [base]}),
        "schema version 1.0": document({"schema_version": 1.0, "tables": [base]}),
        "schema version as text": document({"schema_version": "1", "tables": [base]}),
        "an extra top-level field": document({"schema_version": 1, "tables": [base], "x": 1}),
        "no tables": document({"schema_version": 1}),
        "empty tables": document({"schema_version": 1, "tables": []}),
        "tables not a list": document({"schema_version": 1, "tables": {}}),
        "a table not an object": document({"schema_version": 1, "tables": ["x"]}),
        "a table without grain": changed(grain=ABSENT),
        "a table without format": changed(format=ABSENT),
        "an unknown table field": changed(note="x"),
        "dataset ID without a namespace": changed(dataset_id="observations"),
        "dataset ID in upper case": changed(dataset_id="Example.observations"),
        "dataset ID with a hyphenated table": changed(dataset_id="example.bad-table"),
        "dataset ID not text": changed(dataset_id=1),
        "empty dataset ID": changed(dataset_id=""),
        "duplicate dataset ID": _recipe([base, base]),
        "unsupported format": changed(format="xlsx"),
        "format in upper case": changed(format="CSV"),
        "sources not a list": changed(sources=files[0][0]),
        "no sources": changed(sources=[]),
        "repeated source": changed(sources=[files[0][0], files[0][0]]),
        "source outside the inventory": changed(sources=["datasets/example/raw/9"]),
        "source not text": changed(sources=[0]),
        "empty source": changed(sources=[""]),
        "columns not a list": changed(columns=year),
        "no columns": changed(columns=[]),
        "column not an object": changed(columns=["year"]),
        "column without nullable": changed(columns=[{"name": "year", "type": "INTEGER"}, value]),
        "column with an extra field": changed(columns=[{**year, "unit": "years"}, value]),
        "column name not an identifier": changed(columns=[{**year, "name": "1year"}, value]),
        "column name with a quote": changed(columns=[{**year, "name": 'ye"ar'}, value]),
        "column name not text": changed(columns=[{**year, "name": 2020}, value]),
        "unsupported type": changed(columns=[{**year, "type": "TEXT"}, value]),
        "lower-case type": changed(columns=[{**year, "type": "integer"}, value]),
        "nullable as text": changed(columns=[{**year, "nullable": "false"}, value]),
        "nullable as a number": changed(columns=[{**year, "nullable": 0}, value]),
        "duplicate column names, ignoring case": changed(columns=[year, {**year, "name": "Year"}]),
        "grain not a list": changed(grain="year"),
        "empty grain": changed(grain=[]),
        "grain on a nullable column": changed(grain=["value"]),
        "grain outside the columns": changed(grain=["day"]),
        "repeated grain": changed(grain=["year", "year"]),
        "grain in another case": changed(grain=["YEAR"]),
        "expected rows zero": changed(expected_rows=0),
        "expected rows negative": changed(expected_rows=-1),
        "expected rows true": changed(expected_rows=True),
        "expected rows a float": changed(expected_rows=2.0),
        "expected rows as text": changed(expected_rows="2"),
        "the lab's preflight: sources": changed(sources=["not-in-model"]),
        "the lab's preflight: grain": changed(grain=["not-in-model"]),
        "the lab's preflight: columns": changed(columns=["not-in-model"]),
    }
    cases: dict[str, Any] = {}
    for name, payload in recipes.items():
        recipe = work / "recipe.json"
        recipe.write_bytes(payload)
        cases[name] = _outcome(partial(_recipe_sha256, subject, recipe, inventory))
    return cases


# Curation of every input format, and a batch of several tables.


def formats(subject: Any, work: Path) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    for number, (name, table) in enumerate(_inputs(subject).items()):
        folder = work / str(number)
        folder.mkdir()
        cases[name] = _curation(subject, folder, [table])
    return cases


def batch(subject: Any, work: Path) -> dict[str, Any]:
    inputs = _inputs(subject)
    return _curation(
        subject,
        work,
        [inputs[name] for name in ("csv", "jsonstat", "worldbank-json", "json, every type")],
    )


# Quality gates, refused inputs and outputs that already exist.


def _attempt(subject: Any, plan: Any, resolver: Any, output: Path) -> dict[str, Any]:
    """A curation's outcome and the files it left; DuckDB's own errors by their base class."""
    labels = _Labels()
    outcome: Any
    try:
        result = subject.generic.curate(plan, resolver, output)
    except Exception as error:
        if isinstance(error, import_module("duckdb").Error):
            outcome = "raised duckdb.Error"
        else:
            outcome = _raised(error)
    else:
        _label_digests(labels, result)
        outcome = {"returned rows": [table["rows"] for table in result["tables"]]}
    return {"outcome": outcome, "output": labels.shown(_listing(output))}


def quality(subject: Any, work: Path) -> dict[str, Any]:
    fixtures = Path(subject.fixtures)
    observations = ("csv", OBSERVATIONS, ["year"], 2)
    cases_in: dict[str, tuple[Any, ...]] = {
        "columns in another order": ([b"value,year\n1,2020\n2,2021\n"], *observations),
        "duplicate grain": ([b"year,value\n2020,1\n2020,2\n"], *observations),
        "null in the grain": ([b"year,value\n,1\n2021,2\n"], *observations),
        "infinite value": ([b"year,value\n2020,inf\n2021,2\n"], *observations),
        "one row of two": ([b"year,value\n2020,1\n"], *observations),
        "not a number": ([b"year,value\n2020,not-a-number\n2021,2\n"], *observations),
        "a header only": ([b"year,value\n"], "csv", OBSERVATIONS, ["year"], None),
        "an empty file": ([b""], *observations),
        "a byte order mark": ([b"\xef\xbb\xbfyear,value\n2020,1\n2021,2\n"], *observations),
        "an unterminated quote": ([b'year,value\n2020,"1.5\n2021,2\n'], *observations),
        "an extra field": ([b"year,value\n2020,1,3\n2021,2\n"], *observations),
        "nan": ([b"year,value\n2020,nan\n2021,2\n"], *observations),
        "two files, one row each, duplicate grain": (
            [b"year,value\n2020,1\n", b"year,value\n2020,2\n"],
            *observations,
        ),
        "gzip expected": ([b"year,value\n2020,1\n2021,2\n"], "csv.gz", *observations[1:]),
        "parquet with another schema": (
            [(fixtures / "observations.parquet").read_bytes()],
            "parquet",
            [_col("year", "BIGINT"), _col("value", "DOUBLE", True)],
            ["year"],
            2,
        ),
        "json missing a non-null field": (
            [b'[{"value":1.5},{"year":2021,"value":2}]'],
            "json",
            *observations[1:],
        ),
        "json with a string year": (
            [b'[{"year":"2020","value":1.5},{"year":2021,"value":2}]'],
            "json",
            *observations[1:],
        ),
        "jsonl given a json array": (
            [b'[{"year":2020,"value":1.5},{"year":2021,"value":null}]'],
            "jsonl",
            *observations[1:],
        ),
        "jsonstat with an unknown status type": (
            [_jsonstat({"0": 1.5}, 7)],
            "jsonstat",
            JSONSTAT_COLUMNS,
            ["geo", "time"],
            1,
        ),
        "worldbank page two of two": (
            [_world_bank("NY.GDP.MKTP.CN", [("2025", 1.0)], pages=2)],
            "worldbank-json",
            WORLD_BANK_COLUMNS,
            ["indicator_id", "country_id", "date"],
            1,
        ),
        "sdmx-csv with a missing code column": (
            [SDMX],
            "sdmx-csv",
            SDMX_COLUMNS[1:],
            ["REF_AREA", "MEASURE", "TIME_PERIOD"],
            2,
        ),
    }
    cases: dict[str, Any] = {}
    for number, (name, (payloads, kind, columns, grain, rows)) in enumerate(cases_in.items()):
        folder = (work / str(number)).resolve()
        cache, output = folder / "cache", folder / "silver"
        paths = [f"datasets/example/raw/{index}" for index in range(len(payloads))]
        _cached(cache, payloads)
        recipe = folder / "recipe.json"
        recipe.write_bytes(_recipe([_model("example.checked", paths, kind, columns, grain, rows)]))
        files = list(zip(paths, payloads, strict=True))
        plan = subject.generic.read_plan(recipe, _inventory(subject, files))
        cases[name] = _attempt(subject, plan, subject.mirror.RawResolver(cache), output)
    return cases


def resolution(subject: Any, work: Path) -> dict[str, Any]:
    """Sources the raw cache cannot supply, and outputs overlapping it."""
    payload = b"year,value\n2020,1\n2021,2\n"
    files = [("datasets/example/raw/0", payload)]
    work = work.resolve()
    recipe = work / "recipe.json"
    recipe.write_bytes(_recipe([_model("example.checked", [files[0][0]], *_OBSERVED)]))
    plan = subject.generic.read_plan(recipe, _inventory(subject, files))
    cases: dict[str, Any] = {}

    def run(name: str, cache: Path, output: Path) -> None:
        cases[name] = _attempt(subject, plan, subject.mirror.RawResolver(cache), output)

    run("missing from the offline cache", work / "empty", work / "out-0")
    corrupt = work / "corrupt"
    _cached(corrupt, [payload])
    (corrupt / "sha256" / _sha(payload)).write_bytes(payload.upper())
    run("corrupt in the cache", corrupt, work / "out-1")
    cache = work / "cache"
    _cached(cache, [payload])
    run("output inside the cache", cache, cache / "silver")
    run("cache inside the output", cache, work)
    run("output is the cache", cache, cache)
    run("output beside the cache", cache, work / "out-2")
    return cases


def existing_outputs(subject: Any, work: Path) -> dict[str, Any]:
    """Curating again over an output root whose immutable files were changed or removed."""
    payload = b"year,value\n2020,1.5\n2021,\n"
    files = [("datasets/example/raw/0", payload)]
    work = work.resolve()
    cache = work / "cache"
    _cached(cache, [payload])
    recipe = work / "recipe.json"
    recipe.write_bytes(_recipe([_model("example.checked", [files[0][0]], *_OBSERVED)]))
    plan = subject.generic.read_plan(recipe, _inventory(subject, files))
    resolver = subject.mirror.RawResolver(cache)
    cases: dict[str, Any] = {}

    def run(name: str, change: Callable[[Path, dict[str, Any]], None]) -> None:
        output = work / f"silver-{len(cases)}"
        labels = _Labels()
        first = subject.generic.curate(plan, resolver, output)
        _label_digests(labels, first)
        change(output, first)
        changed = _listing(output)
        cases[name] = {
            "changed": labels.shown(changed),
            "outcome": labels.shown(
                _outcome(lambda: subject.generic.curate(plan, resolver, output) == first)
            ),
            "output": labels.shown(_listing(output)),
        }

    def artifact(output: Path, result: dict[str, Any]) -> Path:
        name: str = result["tables"][0]["artifact"]
        return output / name

    def manifest(output: Path, result: dict[str, Any]) -> Path:
        name: str = result["manifest"]
        return output / name

    def replace_bytes(path: Path) -> None:
        path.unlink()
        path.write_bytes(b"other bytes")

    def replace_with_directory(path: Path) -> None:
        path.unlink()
        path.mkdir()

    def append(path: Path) -> None:
        data = path.read_bytes()
        path.unlink()
        path.write_bytes(data + b"\n")

    def copy(path: Path) -> None:
        data = path.read_bytes()
        path.unlink()
        path.write_bytes(data)

    run("unchanged", lambda output, result: None)
    run("artifact replaced by other bytes", lambda o, r: replace_bytes(artifact(o, r)))
    run("artifact replaced by a directory", lambda o, r: replace_with_directory(artifact(o, r)))
    run("artifact with a byte appended", lambda o, r: append(artifact(o, r)))
    run("artifact replaced by an identical copy", lambda o, r: copy(artifact(o, r)))
    run("artifact removed", lambda o, r: artifact(o, r).unlink())
    run("manifest replaced by other bytes", lambda o, r: replace_bytes(manifest(o, r)))
    run("manifest replaced by an identical copy", lambda o, r: copy(manifest(o, r)))
    run("manifest removed", lambda o, r: manifest(o, r).unlink())
    run("manifest replaced by a directory", lambda o, r: replace_with_directory(manifest(o, r)))
    return cases


def publish(subject: Any, work: Path) -> dict[str, Any]:
    """``_publish``: a hard link to a new name; an existing name must hold the same bytes."""
    source = work / "staged"
    source.write_bytes(b"staged bytes")
    cases: dict[str, Any] = {}

    def run(name: str, prepare: Callable[[Path], None]) -> None:
        target = work / str(len(cases)) / "deeper" / "target"
        prepare(target)
        outcome = _outcome(lambda: subject.generic._publish(source, target))
        cases[name] = {
            "outcome": outcome,
            "target": target.read_bytes().decode() if target.is_file() else "<not a file>",
            "the target is the staged file": target.exists() and os.path.samefile(source, target),
        }

    def write(payload: bytes) -> Callable[[Path], None]:
        def prepare(target: Path) -> None:
            target.parent.mkdir(parents=True)
            target.write_bytes(payload)

        return prepare

    def directory(target: Path) -> None:
        target.mkdir(parents=True)

    run("new, in missing directories", lambda target: None)
    run("the same bytes", write(b"staged bytes"))
    run("other bytes of the same length", write(b"staged BYTES"))
    run("other bytes", write(b"other"))
    run("a directory", directory)
    return cases


# The reviewed adapters, called directly, and their typed conversion.


def _adapted(subject: Any, work: Path, kind: str, payload: bytes, columns: list[Any]) -> Any:
    path = work / f"response-{kind}"
    path.write_bytes(payload)
    table = subject.generic.Table(
        "example.adapted", (), kind, _columns(subject, columns), (columns[0]["name"],), None
    )
    return _outcome(lambda: list(subject.generic._ADAPTERS[kind](path, table)))


def _jsonstat_document(**changes: Any) -> dict[str, Any]:
    document: dict[str, Any] = json.loads(_jsonstat({"0": 1.0}, None))
    document.update(changes)
    return document


def _with_geo(**category: Any) -> bytes:
    document = _jsonstat_document()
    document["dimension"]["geo"] = {"category": category} if category else {}
    return json.dumps(document).encode()


def jsonstat(subject: Any, work: Path) -> dict[str, Any]:
    columns = JSONSTAT_COLUMNS
    payloads: dict[str, Any] = {
        "sparse values and status": _jsonstat({"0": 1.5, "1": 2.0, "3": 4.0}, {"1": "p", "2": ":"}),
        "dense values": _jsonstat([1.0, None, 3.0, 4.0], None),
        "dense status keeps status-only cells": _jsonstat({"0": 1.5}, [None, None, ":", "p"]),
        "one status for every value": _jsonstat({"0": 1.5, "3": 2.0}, "e"),
        "a status array of the wrong size": _jsonstat({"0": 1.5}, [None, ":"]),
        "a status of another type": _jsonstat({"0": 1.5}, 7),
        "a value array of the wrong size": _jsonstat([1.0], None),
        "no values": _jsonstat(None, {"0": "p"}),
        "values as text": _jsonstat("1.5", None),
        "values as numeric text": _jsonstat({"0": "1.5", "1": "-2"}, None),
        "a boolean value": _jsonstat({"0": True}, None),
        "an infinite value": _jsonstat({"0": "inf"}, None),
        "an integer beyond the float range": _jsonstat({"0": 1.0}, None).replace(
            b'{"0": 1.0}', b'{"0": 1' + b"0" * 400 + b"}"
        ),
        "a cell outside the cube": _jsonstat({"4": 1.0}, None),
        "a status outside the cube": _jsonstat({"0": 1.0}, {"9": "p"}),
        "repeated keys": _jsonstat({"0": 1.0}, None).replace(
            b'{"0": 1.0}', b'{"1": 1.0, "1": 2.0}'
        ),
        "an object index with a repeated position": _with_geo(index={"PT": 0, "ES": 0}),
        "an object index skipping a position": _with_geo(index={"PT": 0, "ES": 2}),
        "an object index from one": _with_geo(index={"PT": 1, "ES": 2}),
        "an object index with a boolean position": _with_geo(index={"PT": 0, "ES": True}),
        "an object index in reverse order": _with_geo(index={"PT": 1, "ES": 0}),
        "a list index too short": _with_geo(index=["PT"]),
        "a list index with a repeated code": _with_geo(index=["PT", "PT"]),
        "a list index of numbers": _with_geo(index=[1, 2]),
        "a label instead of an index": _with_geo(label={"PT": "Portugal", "ES": "Spain"}),
        "no category": _with_geo(),
        "not a dataset": json.dumps(_jsonstat_document(**{"class": "collection"})).encode(),
        "version 1.0": json.dumps(_jsonstat_document(version="1.0")).encode(),
        "ids and sizes differ in length": json.dumps(_jsonstat_document(size=[2])).encode(),
        "a size of zero": json.dumps(_jsonstat_document(size=[2, 0])).encode(),
        "a size as text": json.dumps(_jsonstat_document(size=[2, "2"])).encode(),
        "an id not text": json.dumps(_jsonstat_document(id=["geo", 2])).encode(),
        "dimensions not an object": json.dumps(_jsonstat_document(dimension=[])).encode(),
        "a list": b"[]",
        "not JSON": b"{",
        "not UTF-8": b'{"version": "2.0", "class": "dataset", "label": "\xff"}',
    }
    for key in ("01", "+1", "-1", "1.0", " 1", "\u0661"):
        payloads[f"sparse key {key!r}"] = _jsonstat({"0": 1.0, key: 2.0}, None)
    single = _jsonstat_document(id=["geo"], size=[1], value=[3.5], status=None)
    single["dimension"] = {"geo": {"category": {"label": {"PT": "Portugal"}}}}
    payloads["one category given by its label"] = json.dumps(single).encode()
    cases: dict[str, Any] = {}
    for name, payload in payloads.items():
        shape = columns
        if name == "one category given by its label":
            shape = [columns[0], columns[2], columns[3]]
        cases[name] = _adapted(subject, work, "jsonstat", payload, shape)
    swapped = [columns[1], columns[0], *columns[2:]]
    cases["columns not in dimension order"] = _adapted(
        subject, work, "jsonstat", payloads["dense values"], swapped
    )
    typed_time = [columns[0], _col("time", "VARCHAR"), *columns[2:]]
    cases["a dimension typed as text"] = _adapted(
        subject, work, "jsonstat", payloads["dense values"], typed_time
    )
    with _swapped(subject.generic, _MAX_ADAPTED=len(payloads["dense values"]) - 1):
        cases["one byte over the size limit"] = _adapted(
            subject, work, "jsonstat", payloads["dense values"], columns
        )
    with _swapped(subject.generic, _MAX_ADAPTED=len(payloads["dense values"])):
        cases["exactly the size limit"] = _adapted(
            subject, work, "jsonstat", payloads["dense values"], columns
        )
    return cases


def _world_bank_header(payload: bytes, **fields: Any) -> bytes:
    header, body = json.loads(payload)
    for name, value in fields.items():
        if value is ABSENT:
            header.pop(name)
        else:
            header[name] = value
    return json.dumps([header, body]).encode()


def world_bank(subject: Any, work: Path) -> dict[str, Any]:
    one = _world_bank("NY.GDP.MKTP.CN", [("2025", 1.0)])
    payloads: dict[str, Any] = {
        "the lab's first page": _world_bank("NY.GDP.MKTP.CN", [("2025", 3.0e11), ("2024", 2.9e11)]),
        "the lab's second page": _world_bank("SP.POP.TOTL", [("2025", None)]),
        "page counts as decimal text": _world_bank_header(one, page="1", pages="1", total="1"),
        "an empty page": _world_bank("NY.GDP.MKTP.CN", []),
        "an integer date and a value as text": _world_bank("NY.GDP.MKTP.CN", [(2025, "3.5")]),
        "an integral float date": _world_bank("NY.GDP.MKTP.CN", [(2024.0, 7)]),
        "a date as decimal text": _world_bank("NY.GDP.MKTP.CN", [("2024.0", None)]),
        "a fractional decimal": json.dumps(
            [json.loads(one)[0], [{**json.loads(one)[1][0], "decimal": 1.5}]]
        ).encode(),
        "an integral float decimal": json.dumps(
            [json.loads(one)[0], [{**json.loads(one)[1][0], "decimal": 2.0}]]
        ).encode(),
        "null indicator and country": json.dumps(
            [json.loads(one)[0], [{**json.loads(one)[1][0], "indicator": None, "country": None}]]
        ).encode(),
        "a record not an object": json.dumps([json.loads(one)[0], [1]]).encode(),
        "records not a list": json.dumps([json.loads(one)[0], {}]).encode(),
        "a header alone": json.dumps([json.loads(one)[0]]).encode(),
        "a header not an object": json.dumps([[], []]).encode(),
        "an object": json.dumps({"page": 1}).encode(),
        "an error message": json.dumps([{"message": [{"id": "120", "key": "Invalid"}]}]).encode(),
    }
    probes: dict[str, dict[str, Any]] = {
        "page 2": {"page": 2},
        "page '2'": {"page": "2"},
        "pages '01x'": {"pages": "01x"},
        "total true": {"total": True},
        "page null": {"page": None},
        "total 2": {"total": 2},
        "pages missing": {"pages": ABSENT},
        "page 1.0": {"page": 1.0},
        "page '+1'": {"page": "+1"},
        "page '\u0661'": {"page": "\u0661"},
        "pages '01'": {"pages": "01"},
    }
    for name, changes in probes.items():
        payloads[f"header {name}"] = _world_bank_header(one, **changes)
    cases = {
        name: _adapted(subject, work, "worldbank-json", payload, WORLD_BANK_COLUMNS)
        for name, payload in payloads.items()
    }
    reordered = [WORLD_BANK_COLUMNS[1], WORLD_BANK_COLUMNS[0], *WORLD_BANK_COLUMNS[2:]]
    cases["columns in another order"] = _adapted(subject, work, "worldbank-json", one, reordered)
    cases["a column missing"] = _adapted(
        subject, work, "worldbank-json", one, WORLD_BANK_COLUMNS[:-1]
    )
    return cases


def sdmx(subject: Any, work: Path) -> dict[str, Any]:
    counts = SDMX_COUNT_COLUMNS
    cases: dict[str, Any] = {
        "the lab's labelled file": _adapted(subject, work, "sdmx-csv", SDMX, SDMX_COLUMNS),
        "a code column not declared": _adapted(subject, work, "sdmx-csv", SDMX, SDMX_COLUMNS[1:]),
        "code columns in another order": _adapted(
            subject, work, "sdmx-csv", SDMX, [SDMX_COLUMNS[1], SDMX_COLUMNS[0], *SDMX_COLUMNS[2:]]
        ),
        "an empty file": _adapted(subject, work, "sdmx-csv", b"", SDMX_COLUMNS),
        "a header only": _adapted(
            subject, work, "sdmx-csv", SDMX.splitlines(keepends=True)[0], SDMX_COLUMNS
        ),
        "a short row": _adapted(subject, work, "sdmx-csv", SDMX + b"DATAFLOW,PRT\n", SDMX_COLUMNS),
        "a byte order mark": _adapted(
            subject, work, "sdmx-csv", b"\xef\xbb\xbf" + SDMX, SDMX_COLUMNS
        ),
        "a quoted comma": _adapted(
            subject,
            work,
            "sdmx-csv",
            b'STRUCTURE,TIME_PERIOD,OBS_VALUE\n"DATA,FLOW",2024,1\n',
            counts,
        ),
        "an empty value": _adapted(subject, work, "sdmx-csv", _sdmx_counts(""), counts),
        "every digit of 2**53 + 1": _adapted(
            subject, work, "sdmx-csv", _sdmx_counts(str(2**53 + 1)), counts
        ),
        "a negative count": _adapted(subject, work, "sdmx-csv", _sdmx_counts("-12"), counts),
        "a count with a plus sign": _adapted(subject, work, "sdmx-csv", _sdmx_counts("+7"), counts),
        "a lower-case code column": _adapted(
            subject,
            work,
            "sdmx-csv",
            b"STRUCTURE,time_period,TIME_PERIOD,OBS_VALUE\nDATAFLOW,x,2024,1\n",
            counts,
        ),
    }
    for value in ("1.5", "2.0", "1e3", "nan", "0x10", "1_000", " 1", "\u0661"):
        cases[f"count {value!r}"] = _adapted(subject, work, "sdmx-csv", _sdmx_counts(value), counts)
    doubles = [*counts[:2], _col("OBS_VALUE", "DOUBLE")]
    for value in ("inf", "-inf", "nan", "1e3", "\u0661", "1_000"):
        cases[f"double {value!r}"] = _adapted(
            subject, work, "sdmx-csv", _sdmx_counts(value), doubles
        )
    return cases


TYPED_PROBES: dict[str, Any] = {
    "None": None,
    "empty text": "",
    "'0'": "0",
    "'-12'": "-12",
    "'+7'": "+7",
    "'007'": "007",
    "2**53 + 1 as text": str(2**53 + 1),
    "'1.5'": "1.5",
    "'2.0'": "2.0",
    "'1e3'": "1e3",
    "' 1'": " 1",
    "'inf'": "inf",
    "'nan'": "nan",
    "Arabic-Indic one": "\u0661",
    "'abc'": "abc",
    "'true'": "true",
    "True": True,
    "False": False,
    "0": 0,
    "3": 3,
    "2**63": 2**63,
    "2.0": 2.0,
    "2.5": 2.5,
    "-0.0": -0.0,
    "infinity": float("inf"),
    "nan": float("nan"),
    "10**20": 10**20,
    "[1]": [1],
    "{'a': 1}": {"a": 1},
}


def typed(subject: Any, work: Path) -> dict[str, Any]:
    kinds = ("INTEGER", "BIGINT", "DOUBLE", "BOOLEAN", "VARCHAR", "DATE", "TIMESTAMP")
    return {
        name: {kind: _outcome(partial(subject.generic._typed, value, kind)) for kind in kinds}
        for name, value in TYPED_PROBES.items()
    }


def _positions(subject: Any, container: dict[str, Any], total: int) -> list[int]:
    return sorted(subject.generic._cube_positions(container, total))


def counts_and_positions(subject: Any, work: Path) -> dict[str, Any]:
    g = subject.generic
    headers = {
        "1": 1,
        "'1'": "1",
        "'01'": "01",
        "''": "",
        "'1.0'": "1.0",
        "True": True,
        "None": None,
        "-1": -1,
        "1.0": 1.0,
        "'\u0661'": "\u0661",
        "'1 '": "1 ",
    }
    positions = {
        "0 and 3 of 4": ({"0": 1, "3": 1}, 4),
        "4 of 4": ({"4": 1}, 4),
        "'01'": ({"01": 1}, 4),
        "none": ({}, 4),
        "'-0'": ({"-0": 1}, 4),
        "'10' of 11": ({"10": 1}, 11),
    }
    return {
        "_header_count": {
            name: _outcome(partial(g._header_count, {"page": value}, "page"))
            for name, value in headers.items()
        },
        "_header_count, missing": _outcome(lambda: g._header_count({}, "total")),
        "_cube_positions": {
            name: _outcome(partial(_positions, subject, container, total))
            for name, (container, total) in positions.items()
        },
    }


# The curation command.


class _Mirror:
    """An in-memory registry mirror that logs each object it opens."""

    def __init__(self, log: list[str], objects: dict[str, bytes]) -> None:
        self.log = log
        self.objects = objects

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        self.log.append(f"open_reader({key})")
        payload = self.objects[key]
        yield len(payload), io.BytesIO(payload)


def _command(
    subject: Any, argv: list[str], environ: Mapping[str, str], labels: _Labels
) -> dict[str, Any]:
    """Run the command's ``main``: its exit status, standard output and standard error."""
    stdout, stderr = io.StringIO(), io.StringIO()
    status: Any = None
    with _environment(COMMAND_ENVIRONMENT), redirect_stdout(stdout), redirect_stderr(stderr):
        try:
            subject.cli.main(argv, environ=environ)
        except SystemExit as stop:
            status = stop.code
        except Exception as error:
            status = _raised(error)
    shown: dict[str, Any] = {"exit": status, "stderr": labels.shown(stderr.getvalue())}
    output = stdout.getvalue()
    try:
        result = json.loads(output)
    except ValueError:
        shown["stdout"] = labels.shown(output)
        return shown
    if "manifest_sha256" in result:
        _label_digests(labels, result)
        shown["stdout"] = _portable(result, labels)
        shown["stdout is the receipt as sorted JSON"] = (
            output == json.dumps(result, sort_keys=True) + "\n"
        )
        shown[PARQUET] = output
    else:
        shown["stdout"] = result
        shown["stdout is sorted JSON"] = output == json.dumps(result, sort_keys=True) + "\n"
    return shown


def _documents(work: Path, files: list[tuple[str, bytes]]) -> tuple[Path, Path]:
    """The pinned inventory and catalogue documents of a registry with ``files``."""
    manifest, catalog = work / "inventory.json", work / "catalog.json"
    entries = [
        {
            "dataset_id": path.split("/")[1],
            "path": path,
            "sha256": _sha(payload),
            "bytes": len(payload),
            "key": f"sha256/{_sha(payload)}",
        }
        for path, payload in files
    ]
    document = {
        "commit": COMMIT,
        "key_format": "sha256/<sha256 of the file bytes>",
        "files": entries,
    }
    manifest.write_bytes(json.dumps(document).encode())
    datasets = sorted({path.split("/")[1] for path, _ in files})
    catalog.write_bytes(
        json.dumps(
            {
                "schema_version": 1,
                "datasets": [{"id": d, "path": f"datasets/{d}"} for d in datasets],
            }
        ).encode()
    )
    return manifest, catalog


def command(subject: Any, work: Path) -> dict[str, Any]:
    work = work.resolve()
    files = [
        ("datasets/example/raw/0", b"year,value\n2020,1.5\n"),
        ("datasets/example/raw/1", b"year,value\n2021,\n"),
    ]
    manifest, catalog = _documents(work, files)
    recipe = work / "recipe.json"
    paths = [path for path, _ in files]
    recipe.write_bytes(_recipe([_model("example.observations", paths, *_OBSERVED)]))
    other = work / "other.json"
    other.write_bytes(
        _recipe([_model("example.observations", ["datasets/example/raw/9"], *_OBSERVED)])
    )
    cache, empty = work / "cache", work / "empty"
    _cached(cache, [payload for _, payload in files])
    log: list[str] = []
    stand_in = _Mirror(log, {f"sha256/{_sha(payload)}": payload for _, payload in files})
    failure: list[Exception] = []

    def opener(*arguments: Any, **options: Any) -> Any:
        log.append(
            f"open_registry_mirror{json.dumps([arguments[:2], sorted(arguments[2]), options])}"
        )
        if failure:
            raise failure[0]
        return stand_in

    labels = _Labels()
    labels.path(work, "<work>")
    common = ["--recipe", str(recipe), "--manifest", str(manifest), "--catalog", str(catalog)]
    common += ["--commit", COMMIT]
    r2 = ["--backend", "r2"]
    location = ["--r2-bucket", "example-other", "--r2-endpoint", "https://example.invalid"]
    cases: dict[str, Any] = {}

    def run(name: str, *argv: str, environ: Mapping[str, str] = MIRROR_SETTINGS) -> None:
        log.clear()
        with _swapped(subject.cli, open_registry_mirror=opener):
            result = _command(subject, list(argv), environ, labels)
        cases[name] = {"calls": list(log), **result}

    run("plan", *common, "--plan")
    run("plan, r2", *common, *r2, "--plan")
    run("plan, r2 with a location", *common, *r2, *location, "--plan")
    run("plan with an output root", *common, "--plan", "--output-root", str(work / "unused"))
    run("plan, another commit", *common[:-1], "f" * 40, "--plan")
    run("plan, a short commit", *common[:-1], COMMIT[:7], "--plan")
    run("plan, a source outside the inventory", *common[:1], str(other), *common[2:], "--plan")
    run("plan, a missing recipe", *common[:1], str(work / "missing.json"), *common[2:], "--plan")
    run("no output root", *common)
    run("a bucket without r2", *common, "--plan", "--r2-bucket", "example-other")
    run("an endpoint without r2", *common, "--plan", "--r2-endpoint", "https://example.invalid")
    run("no recipe", *common[2:], "--plan")
    run("unknown argument", *common, "--plan", "--verbose")
    run("help", "--help")
    output = ["--output-root", str(work / "silver"), "--cache-root", str(cache)]
    run("curate offline", *common, *output, environ={})
    run("curate offline again", *common, *output, environ={})
    miss = ["--output-root", str(work / "silver-r2"), "--cache-root", str(empty)]
    run("curate offline, missing from the cache", *common, *miss, environ={})
    run("curate r2, missing from the cache", *common, *r2, *miss)
    run("curate r2 again, now cached", *common, *r2, *miss)
    elsewhere = ["--output-root", str(work / "silver-3"), "--cache-root", str(work / "cache-3")]
    run("curate r2 with a location", *common, *r2, *location, *elsewhere, environ={})
    failure.append(RuntimeError(f"AccessDenied for {MIRROR_SETTINGS['DPL_MIRROR_ACCESS_KEY_ID']}"))
    failing = ["--output-root", str(work / "silver-4"), "--cache-root", str(work / "cache-4")]
    run("curate r2, the mirror fails", *common, *r2, *failing)
    failure.clear()
    run(
        "curate, the output overlaps the cache",
        *common,
        "--output-root",
        str(cache),
        "--cache-root",
        str(cache),
    )

    class RecordingResolver:
        def __init__(self, cache_root: Path, *, mirror_factory: Any = None) -> None:
            self.cache_root = cache_root.expanduser().resolve()
            below = cache_root.relative_to(Path.home()).as_posix()
            factory = "None" if mirror_factory is None else "a factory"
            log.append(f"RawResolver(<home>/{below}, mirror_factory={factory})")

        def resolve(self, pin: Any) -> Any:
            log.append(f"resolve({pin.key})")
            raise LookupError("stopped by the recording resolver")

    with _swapped(subject.cli, RawResolver=RecordingResolver):
        default = ["--output-root", str(work / "silver-5")]
        run("default cache root", *common, *default, environ={})
        run("default cache root, r2", *common, *r2, *default)

    def unset() -> None:
        empty_cache = [
            "--output-root",
            str(work / "silver-6"),
            "--cache-root",
            str(work / "cache-6"),
        ]
        result = _command(subject, [*common, *r2, *empty_cache], {}, labels)
        cases["curate r2 without mirror settings"] = {"calls": [], **result}

    unset()
    path = os.pathsep.join(filter(None, (str(subject.path), os.environ.get("PYTHONPATH"))))
    process = subprocess.run(
        [sys.executable, "-m", subject.cli.__name__, *common, "--plan"],
        capture_output=True,
        text=True,
        cwd=work,
        env={**os.environ, **COMMAND_ENVIRONMENT, "PYTHONPATH": path},
        check=False,
    )
    cases["run as a script"] = {
        "exit": process.returncode,
        "stdout": json.loads(process.stdout) if process.returncode == 0 else process.stdout,
        "stderr": labels.shown(process.stderr),
    }
    cases["files"] = labels.shown(
        {name: _listing(work / name) for name in ("silver", "silver-r2", "empty", "cache-3")}
    )
    return cases


def scenarios() -> dict[str, Callable[[Any, Path], dict[str, Any]]]:
    return {
        function.__name__: function
        for function in (
            constants,
            plans,
            plan_refusals,
            formats,
            batch,
            quality,
            resolution,
            existing_outputs,
            publish,
            jsonstat,
            world_bank,
            sdmx,
            typed,
            counts_and_positions,
            command,
        )
    }


# End of the scenario code.

FROZEN: dict[str, Any] = {
    "constants": {
        "ADAPTED_FORMATS": ["jsonstat", "sdmx-csv", "worldbank-json"],
        "_FORMATS": [
            "csv",
            "csv.gz",
            "json",
            "jsonl",
            "jsonstat",
            "parquet",
            "sdmx-csv",
            "worldbank-json",
        ],
        "_TYPES": ["BIGINT", "BOOLEAN", "DATE", "DOUBLE", "INTEGER", "TIMESTAMP", "VARCHAR"],
        "_MAX_RECIPE": 1048576,
        "_MAX_ADAPTED": 67108864,
        "_WORLD_BANK_COLUMNS": [
            "indicator_id",
            "indicator",
            "country_id",
            "country",
            "countryiso3code",
            "date",
            "value",
            "unit",
            "obs_status",
            "decimal",
        ],
        "patterns": {
            "_IDENTIFIER": "[A-Za-z_][A-Za-z0-9_]*",
            "_SDMX_CODE": "[A-Z][A-Z0-9_]*",
            "_INTEGER_TEXT": "[+-]?[0-9]+",
            "_POSITION_KEY": "0|[1-9][0-9]*",
            "_TABLE_ID": "[a-z0-9][a-z0-9-]*\\.[a-z][a-z0-9_]*",
        },
        "_ADAPTERS": {
            "jsonstat": "_jsonstat_rows",
            "worldbank-json": "_worldbank_rows",
            "sdmx-csv": "_sdmx_rows",
        },
        "dataclasses": {
            "Column": {
                "fields": ["name", "kind", "nullable"],
                "slots": ["name", "kind", "nullable"],
                "frozen": True,
            },
            "Table": {
                "fields": ["dataset_id", "sources", "format", "columns", "grain", "expected_rows"],
                "slots": ["dataset_id", "sources", "format", "columns", "grain", "expected_rows"],
                "frozen": True,
            },
            "Plan": {
                "fields": ["inventory", "recipe_sha256", "tables"],
                "slots": ["inventory", "recipe_sha256", "tables"],
                "frozen": True,
            },
        },
        "CurationError": ["CurationError", "ValueError", "Exception", "BaseException", "object"],
        "_identifier": '"year"',
        "_schema": "'year': 'INTEGER', 'value': 'DOUBLE'",
    },
    "plans": {
        "the lab's test recipe": {
            "the inventory is the one given": True,
            "recipe_sha256": "78c3731799efa5adba8650fa89cb9e8b05eccda6760c4ed160bf68d0328b9c8d",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "sources": ["datasets/example/raw/0"],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": 2,
                    "tuples": ["tuple", "tuple"],
                }
            ],
        },
        "the same recipe, indented": {
            "the inventory is the one given": True,
            "recipe_sha256": "4649231217542fd84920f45b7b4fec8742c9fc4e6b1f49acfacfe260b75c889f",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "sources": ["datasets/example/raw/0"],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": 2,
                    "tuples": ["tuple", "tuple"],
                }
            ],
        },
        "every format and type": {
            "the inventory is the one given": True,
            "recipe_sha256": "7fe21dc05916e4ab48d9b4b83a7a214c272399408076cf0dcf15f1abbedaf570",
            "tables": [
                {
                    "dataset_id": "example.csv",
                    "sources": ["datasets/example/raw/0"],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": 2,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example.csv_gz",
                    "sources": ["datasets/example/raw/1"],
                    "sources are the inventory's files": True,
                    "format": "csv.gz",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": None,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example.parquet",
                    "sources": ["datasets/example/raw/2"],
                    "sources are the inventory's files": True,
                    "format": "parquet",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": 1,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example.json",
                    "sources": ["datasets/example/raw/0", "datasets/example/raw/1"],
                    "sources are the inventory's files": True,
                    "format": "json",
                    "columns": [
                        ["id", "VARCHAR", False],
                        ["count", "BIGINT", False],
                        ["small", "INTEGER", False],
                        ["ratio", "DOUBLE", False],
                        ["flag", "BOOLEAN", False],
                        ["day", "DATE", False],
                        ["at", "TIMESTAMP", False],
                        ["note", "VARCHAR", True],
                    ],
                    "grain": ["id", "day"],
                    "expected_rows": 3,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example.jsonl",
                    "sources": ["datasets/example/raw/1"],
                    "sources are the inventory's files": True,
                    "format": "jsonl",
                    "columns": [
                        ["id", "VARCHAR", False],
                        ["count", "BIGINT", False],
                        ["small", "INTEGER", False],
                        ["ratio", "DOUBLE", False],
                        ["flag", "BOOLEAN", False],
                        ["day", "DATE", False],
                        ["at", "TIMESTAMP", False],
                        ["note", "VARCHAR", True],
                    ],
                    "grain": ["at"],
                    "expected_rows": None,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example.jsonstat",
                    "sources": ["datasets/example/raw/2"],
                    "sources are the inventory's files": True,
                    "format": "jsonstat",
                    "columns": [
                        ["geo", "VARCHAR", False],
                        ["time", "INTEGER", False],
                        ["value", "DOUBLE", True],
                        ["status", "VARCHAR", True],
                    ],
                    "grain": ["geo", "time"],
                    "expected_rows": 4,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example.worldbank",
                    "sources": ["datasets/example/raw/0"],
                    "sources are the inventory's files": True,
                    "format": "worldbank-json",
                    "columns": [
                        ["indicator_id", "VARCHAR", False],
                        ["indicator", "VARCHAR", False],
                        ["country_id", "VARCHAR", False],
                        ["country", "VARCHAR", False],
                        ["countryiso3code", "VARCHAR", False],
                        ["date", "INTEGER", False],
                        ["value", "DOUBLE", True],
                        ["unit", "VARCHAR", True],
                        ["obs_status", "VARCHAR", True],
                        ["decimal", "INTEGER", True],
                    ],
                    "grain": ["indicator_id", "date"],
                    "expected_rows": None,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example.sdmx",
                    "sources": ["datasets/example/raw/1"],
                    "sources are the inventory's files": True,
                    "format": "sdmx-csv",
                    "columns": [
                        ["STRUCTURE", "VARCHAR", False],
                        ["REF_AREA", "VARCHAR", False],
                        ["MEASURE", "VARCHAR", False],
                        ["TIME_PERIOD", "INTEGER", False],
                        ["OBS_VALUE", "DOUBLE", False],
                    ],
                    "grain": ["REF_AREA"],
                    "expected_rows": 5,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "example-2.sdmx_counts",
                    "sources": ["datasets/example/raw/2"],
                    "sources are the inventory's files": True,
                    "format": "sdmx-csv",
                    "columns": [
                        ["STRUCTURE", "VARCHAR", False],
                        ["TIME_PERIOD", "INTEGER", False],
                        ["OBS_VALUE", "BIGINT", False],
                    ],
                    "grain": ["TIME_PERIOD"],
                    "expected_rows": 9,
                    "tuples": ["tuple", "tuple"],
                },
            ],
        },
        "several sources, in recipe order": {
            "the inventory is the one given": True,
            "recipe_sha256": "f31d004bdb80f465acc7a1ebd43dc7ed93b69a574b71bd6c8cafd670575d6042",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "sources": [
                        "datasets/example/raw/2",
                        "datasets/example/raw/0",
                        "datasets/example/raw/1",
                    ],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": 2,
                    "tuples": ["tuple", "tuple"],
                }
            ],
        },
        "expected rows null": {
            "the inventory is the one given": True,
            "recipe_sha256": "0d735bafdf28279370687a74ad00d137b46ea74e2e7c61c2641dd8922da0c818",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "sources": ["datasets/example/raw/0"],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": None,
                    "tuples": ["tuple", "tuple"],
                }
            ],
        },
        "column names differing in case only from the grain": {
            "the inventory is the one given": True,
            "recipe_sha256": "c1f713999558e52781be068834f64298aa6f8bcee99e9a9f66a3a972fb0f2ce5",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "sources": ["datasets/example/raw/0"],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [["year", "INTEGER", False], ["Value", "DOUBLE", False]],
                    "grain": ["year"],
                    "expected_rows": 2,
                    "tuples": ["tuple", "tuple"],
                }
            ],
        },
        "exactly 1 MiB": {
            "the inventory is the one given": True,
            "recipe_sha256": "55404ae9d5a6addb193deaf6cfaa07aa28c0ff39d5fda4d3ae9310881a521ad4",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "sources": ["datasets/example/raw/0"],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [["year", "INTEGER", False], ["value", "DOUBLE", True]],
                    "grain": ["year"],
                    "expected_rows": 2,
                    "tuples": ["tuple", "tuple"],
                }
            ],
        },
        "1 MiB and one byte": "raised CurationError: Recipe exceeds 1 MiB.",
        "the pilot recipe (LF line endings)": {
            "the inventory is the one given": True,
            "recipe_sha256": "3c5f5d30fde057b9d53b8324028c8dc424b70432117ffd724b4976e2a1ec662d",
            "tables": [
                {
                    "dataset_id": "house-techno.city_population",
                    "sources": [
                        (
                            "datasets/house-techno-origins-and-earnings-2026-12-01/raw/city_"
                            "population.csv"
                        )
                    ],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [
                        ["city", "VARCHAR", False],
                        ["state", "VARCHAR", False],
                        ["census_year", "INTEGER", False],
                        ["population", "BIGINT", False],
                        ["source_url", "VARCHAR", False],
                    ],
                    "grain": ["city", "state", "census_year"],
                    "expected_rows": 16,
                    "tuples": ["tuple", "tuple"],
                },
                {
                    "dataset_id": "nypd-history.murders_year",
                    "sources": [
                        "datasets/nypd-murders-1939-2017-2026-12-03/raw/nypd_murders_1939_2017.csv"
                    ],
                    "sources are the inventory's files": True,
                    "format": "csv",
                    "columns": [
                        ["year", "INTEGER", False],
                        ["murders", "BIGINT", False],
                        ["rate_per_100k", "DOUBLE", False],
                        ["population_basis", "BIGINT", False],
                    ],
                    "grain": ["year"],
                    "expected_rows": 79,
                    "tuples": ["tuple", "tuple"],
                },
            ],
        },
        "a missing recipe file": "raised FileNotFoundError",
    },
    "plan_refusals": {
        "not JSON": "raised CurationError: Invalid recipe JSON.",
        "not UTF-8": "raised CurationError: Invalid recipe JSON.",
        "empty": "raised CurationError: Invalid recipe JSON.",
        "a list": "raised CurationError: Invalid recipe JSON.",
        "a UTF-8 byte order mark": (
            "cc2ca20f3600990c230e6e05be504b574a449193f97c4ff8066bd3ee98890e2e"
        ),
        "schema version 2": "raised CurationError: Expected a v1 generic Silver recipe.",
        "schema version true": "raised CurationError: Expected a v1 generic Silver recipe.",
        "schema version 1.0": "raised CurationError: Expected a v1 generic Silver recipe.",
        "schema version as text": "raised CurationError: Expected a v1 generic Silver recipe.",
        "an extra top-level field": "raised CurationError: Expected a v1 generic Silver recipe.",
        "no tables": "raised CurationError: Expected a v1 generic Silver recipe.",
        "empty tables": "raised CurationError: Expected a nonempty recipe list.",
        "tables not a list": "raised CurationError: Expected a nonempty recipe list.",
        "a table not an object": "raised CurationError: Expected a recipe JSON object.",
        "a table without grain": "raised CurationError: Invalid table recipe fields.",
        "a table without format": "raised CurationError: Invalid table recipe fields.",
        "an unknown table field": "raised CurationError: Invalid table recipe fields.",
        "dataset ID without a namespace": (
            "raised CurationError: Invalid, duplicate or unsupported table model."
        ),
        "dataset ID in upper case": (
            "raised CurationError: Invalid, duplicate or unsupported table model."
        ),
        "dataset ID with a hyphenated table": (
            "raised CurationError: Invalid, duplicate or unsupported table model."
        ),
        "dataset ID not text": "raised CurationError: Expected a nonempty recipe string.",
        "empty dataset ID": "raised CurationError: Expected a nonempty recipe string.",
        "duplicate dataset ID": (
            "raised CurationError: Invalid, duplicate or unsupported table model."
        ),
        "unsupported format": (
            "raised CurationError: Invalid, duplicate or unsupported table model."
        ),
        "format in upper case": (
            "raised CurationError: Invalid, duplicate or unsupported table model."
        ),
        "sources not a list": "raised CurationError: Expected a nonempty recipe list.",
        "no sources": "raised CurationError: Expected a nonempty recipe list.",
        "repeated source": (
            "raised CurationError: Source paths must uniquely identify canonical inventory files."
        ),
        "source outside the inventory": (
            "raised CurationError: Source paths must uniquely identify canonical inventory files."
        ),
        "source not text": "raised CurationError: Expected a nonempty recipe string.",
        "empty source": "raised CurationError: Expected a nonempty recipe string.",
        "columns not a list": "raised CurationError: Expected a nonempty recipe list.",
        "no columns": "raised CurationError: Expected a nonempty recipe list.",
        "column not an object": "raised CurationError: Expected a recipe JSON object.",
        "column without nullable": (
            "raised CurationError: Expected name, type and nullable in each column."
        ),
        "column with an extra field": (
            "raised CurationError: Expected name, type and nullable in each column."
        ),
        "column name not an identifier": (
            "raised CurationError: Invalid column identifier or unsupported SQL type."
        ),
        "column name with a quote": (
            "raised CurationError: Invalid column identifier or unsupported SQL type."
        ),
        "column name not text": "raised CurationError: Expected a nonempty recipe string.",
        "unsupported type": (
            "raised CurationError: Invalid column identifier or unsupported SQL type."
        ),
        "lower-case type": (
            "raised CurationError: Invalid column identifier or unsupported SQL type."
        ),
        "nullable as text": "raised CurationError: Column nullability must be boolean.",
        "nullable as a number": "raised CurationError: Column nullability must be boolean.",
        "duplicate column names, ignoring case": "raised CurationError: Duplicate column names.",
        "grain not a list": "raised CurationError: Expected a nonempty recipe list.",
        "empty grain": "raised CurationError: Expected a nonempty recipe list.",
        "grain on a nullable column": (
            "raised CurationError: Grain must select unique nonnullable columns."
        ),
        "grain outside the columns": (
            "raised CurationError: Grain must select unique nonnullable columns."
        ),
        "repeated grain": "raised CurationError: Grain must select unique nonnullable columns.",
        "grain in another case": (
            "raised CurationError: Grain must select unique nonnullable columns."
        ),
        "expected rows zero": "raised CurationError: Expected rows must be a positive integer.",
        "expected rows negative": "raised CurationError: Expected rows must be a positive integer.",
        "expected rows true": "raised CurationError: Expected rows must be a positive integer.",
        "expected rows a float": "raised CurationError: Expected rows must be a positive integer.",
        "expected rows as text": "raised CurationError: Expected rows must be a positive integer.",
        "the lab's preflight: sources": (
            "raised CurationError: Source paths must uniquely identify canonical inventory files."
        ),
        "the lab's preflight: grain": (
            "raised CurationError: Grain must select unique nonnullable columns."
        ),
        "the lab's preflight: columns": "raised CurationError: Expected a recipe JSON object.",
    },
    "formats": {
        "csv": {
            "recipe_sha256": "3bd109aef9227404acd5d9e3c2ecb6016f5bc4b58eb8c1b0217ed72d6161c613",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.csv",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "csv",
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "rows": 2,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c"
                                    "8a"
                                ),
                                "size_bytes": 20,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-1",
                                "sha256": (
                                    "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a922"
                                    "68"
                                ),
                                "size_bytes": 17,
                            },
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "3bd109aef9227404acd5d9e3c2ecb6016f5bc4b58eb8c1b0217ed72d6161c613",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.csv",
                        "format": "csv",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c"
                                    "8a"
                                ),
                                "size_bytes": 20,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-1",
                                "sha256": (
                                    "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a922"
                                    "68"
                                ),
                                "size_bytes": 17,
                            },
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_csv(?, header=true, "
                        "auto_detect=false, columns={'year': 'INTEGER', 'value': 'DOUBLE'}, "
                        "delim=',', compression='none', strict_mode=true, ignore_errors=false)"
                    ),
                    [
                        (
                            "<cache>/sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8"
                            "460475c8a"
                        )
                    ],
                ],
                [
                    (
                        "INSERT INTO silver_rows SELECT * FROM read_csv(?, header=true, auto_"
                        "detect=false, columns={'year': 'INTEGER', 'value': 'DOUBLE'}, delim=',', "
                        "compression='none', strict_mode=true, ignore_errors=false)"
                    ),
                    [
                        (
                            "<cache>/sha256/9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82"
                            "338a92268"
                        )
                    ],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                'SELECT count(*) FROM silver_rows WHERE "year" IS NULL OR NOT isfinite("value")',
                (
                    'SELECT count(*) FROM (SELECT "year" FROM silver_rows GROUP BY "year" HAVING '
                    "count(*) > 1)"
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "year") TO ? (FORMAT PARQUET, '
                        "COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {},
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [["year", "INTEGER"], ["value", "DOUBLE"]],
                    "rows": [[2020, 1.5], [2021, None]],
                    "canonical_sha256": (
                        "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "9f44fec97d43841878bc1ec25807016d7c68af88b77fe4135c95b3d6d09079f7"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"3bd109aef9227404acd5d9e3c2ecb6016f5bc4b58eb8c1b0217ed72d6161c613",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE"}],"dataset_id":"example.csv","format":"csv",'
                    '"grain":["year"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95","rows":2,'
                    '"size_bytes":355,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de84604'
                    '75c8a","size_bytes":20},{"dataset_id":"example","path":"datasets/example/raw/'
                    '0-1","sha256":"9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a9226'
                    '8","size_bytes":17}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/9f44fec97d43841878bc1ec25807016d7c68af88b77fe4135c95b3d6d090"
                            "79f7.json"
                        ),
                        1161,
                    ],
                    [
                        (
                            "parquet/837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a"
                            "95.parquet"
                        ),
                        355,
                    ],
                ],
            },
        },
        "csv.gz": {
            "recipe_sha256": "cd7d519486255c64cff5f84fedaaa8cd77885a7ce9ce91dd4081ecf6e4527382",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.csv_gz",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "csv.gz",
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "rows": 2,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "d319e85941ae349741b8e044c34ca29111a273411459fdbcc82f8f732a0051"
                                    "34"
                                ),
                                "size_bytes": 43,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "cd7d519486255c64cff5f84fedaaa8cd77885a7ce9ce91dd4081ecf6e4527382",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.csv_gz",
                        "format": "csv.gz",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "d319e85941ae349741b8e044c34ca29111a273411459fdbcc82f8f732a0051"
                                    "34"
                                ),
                                "size_bytes": 43,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_csv(?, header=true, "
                        "auto_detect=false, columns={'year': 'INTEGER', 'value': 'DOUBLE'}, "
                        "delim=',', compression='gzip', strict_mode=true, ignore_errors=false)"
                    ),
                    [
                        (
                            "<cache>/sha256/d319e85941ae349741b8e044c34ca29111a273411459fdbcc82f8f7"
                            "32a005134"
                        )
                    ],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                'SELECT count(*) FROM silver_rows WHERE "year" IS NULL OR NOT isfinite("value")',
                (
                    'SELECT count(*) FROM (SELECT "year" FROM silver_rows GROUP BY "year" HAVING '
                    "count(*) > 1)"
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "year") TO ? (FORMAT PARQUET, '
                        "COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {},
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [["year", "INTEGER"], ["value", "DOUBLE"]],
                    "rows": [[2020, 1.5], [2021, None]],
                    "canonical_sha256": (
                        "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "513fbdb1622e3a9d74ecb683ee42159a21240ac054d7bda9c8bd10258017665a"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"cd7d519486255c64cff5f84fedaaa8cd77885a7ce9ce91dd4081ecf6e4527382",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE"}],"dataset_id":"example.csv_gz","format":"csv.'
                    'gz","grain":["year"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95","rows":2,'
                    '"size_bytes":355,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"d319e85941ae349741b8e044c34ca29111a273411459fdbcc82f8f732a0'
                    '05134","size_bytes":43}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/513fbdb1622e3a9d74ecb683ee42159a21240ac054d7bda9c8bd10258017"
                            "665a.json"
                        ),
                        1016,
                    ],
                    [
                        (
                            "parquet/837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a"
                            "95.parquet"
                        ),
                        355,
                    ],
                ],
            },
        },
        "parquet": {
            "recipe_sha256": "fb81af815f7906ad2faeac63d25ec8497fb50f8d19be0673e35603cec830f44a",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.parquet",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "parquet",
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "rows": 2,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f22887"
                                    "34"
                                ),
                                "size_bytes": 338,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "fb81af815f7906ad2faeac63d25ec8497fb50f8d19be0673e35603cec830f44a",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.parquet",
                        "format": "parquet",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f22887"
                                    "34"
                                ),
                                "size_bytes": 338,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    "DESCRIBE SELECT * FROM read_parquet(?)",
                    [
                        (
                            "<cache>/sha256/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec20"
                            "4f2288734"
                        )
                    ],
                ],
                [
                    "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_parquet(?)",
                    [
                        (
                            "<cache>/sha256/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec20"
                            "4f2288734"
                        )
                    ],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                'SELECT count(*) FROM silver_rows WHERE "year" IS NULL OR NOT isfinite("value")',
                (
                    'SELECT count(*) FROM (SELECT "year" FROM silver_rows GROUP BY "year" HAVING '
                    "count(*) > 1)"
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "year") TO ? (FORMAT PARQUET, '
                        "COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {},
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [["year", "INTEGER"], ["value", "DOUBLE"]],
                    "rows": [[2020, 1.5], [2021, None]],
                    "canonical_sha256": (
                        "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "b2ff613f604df167495eff7fac2e0d20db8d6d51d27108fec0c923925b566c10"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"fb81af815f7906ad2faeac63d25ec8497fb50f8d19be0673e35603cec830f44a",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE"}],"dataset_id":"example.parquet","format":'
                    '"parquet","grain":["year"],"layer":"silver","model_version":1,"parquet_'
                    'sha256":"837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95",'
                    '"rows":2,"size_bytes":355,"sources":[{"dataset_id":"example","path":"datasets/'
                    'example/raw/0-0","sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14'
                    'ec204f2288734","size_bytes":338}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/b2ff613f604df167495eff7fac2e0d20db8d6d51d27108fec0c923925b56"
                            "6c10.json"
                        ),
                        1019,
                    ],
                    [
                        (
                            "parquet/837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a"
                            "95.parquet"
                        ),
                        355,
                    ],
                ],
            },
        },
        "json": {
            "recipe_sha256": "e287b48a8733564fd7e6e1a61f6f30ebbaf702217cc3e04f3e63c49a22062574",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.json",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "json",
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "rows": 2,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "5adbdc4a472756aa8db3fce855b5509a85593e7d329a9c1152526873768d97"
                                    "d2"
                                ),
                                "size_bytes": 54,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "e287b48a8733564fd7e6e1a61f6f30ebbaf702217cc3e04f3e63c49a22062574",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.json",
                        "format": "json",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "5adbdc4a472756aa8db3fce855b5509a85593e7d329a9c1152526873768d97"
                                    "d2"
                                ),
                                "size_bytes": 54,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, "
                        "format='array', records=true, columns={'year': 'INTEGER', 'value': "
                        "'DOUBLE'}, ignore_errors=false)"
                    ),
                    [
                        (
                            "<cache>/sha256/5adbdc4a472756aa8db3fce855b5509a85593e7d329a9c115252687"
                            "3768d97d2"
                        )
                    ],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                'SELECT count(*) FROM silver_rows WHERE "year" IS NULL OR NOT isfinite("value")',
                (
                    'SELECT count(*) FROM (SELECT "year" FROM silver_rows GROUP BY "year" HAVING '
                    "count(*) > 1)"
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "year") TO ? (FORMAT PARQUET, '
                        "COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {},
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [["year", "INTEGER"], ["value", "DOUBLE"]],
                    "rows": [[2020, 1.5], [2021, None]],
                    "canonical_sha256": (
                        "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "a8a69fc1ed4c347ec129e99447f9c15011d18fb4671d19e3af640f47b7b0b0b4"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"e287b48a8733564fd7e6e1a61f6f30ebbaf702217cc3e04f3e63c49a22062574",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE"}],"dataset_id":"example.json","format":"json",'
                    '"grain":["year"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95","rows":2,'
                    '"size_bytes":355,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"5adbdc4a472756aa8db3fce855b5509a85593e7d329a9c1152526873768'
                    'd97d2","size_bytes":54}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/a8a69fc1ed4c347ec129e99447f9c15011d18fb4671d19e3af640f47b7b0"
                            "b0b4.json"
                        ),
                        1012,
                    ],
                    [
                        (
                            "parquet/837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a"
                            "95.parquet"
                        ),
                        355,
                    ],
                ],
            },
        },
        "jsonl": {
            "recipe_sha256": "9acef36793826abdde3463aacf70ca93bf7c2b07ad649f2df814bb389f4a875d",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.jsonl",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "jsonl",
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "rows": 2,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "4b20bbf7b8beae04232983444734860af2b1e2a06fefc4be2ef36ff43d2a76"
                                    "cd"
                                ),
                                "size_bytes": 53,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "9acef36793826abdde3463aacf70ca93bf7c2b07ad649f2df814bb389f4a875d",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.jsonl",
                        "format": "jsonl",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "4b20bbf7b8beae04232983444734860af2b1e2a06fefc4be2ef36ff43d2a76"
                                    "cd"
                                ),
                                "size_bytes": 53,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, "
                        "format='newline_delimited', records=true, columns={'year': 'INTEGER', "
                        "'value': 'DOUBLE'}, ignore_errors=false)"
                    ),
                    [
                        (
                            "<cache>/sha256/4b20bbf7b8beae04232983444734860af2b1e2a06fefc4be2ef36ff"
                            "43d2a76cd"
                        )
                    ],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                'SELECT count(*) FROM silver_rows WHERE "year" IS NULL OR NOT isfinite("value")',
                (
                    'SELECT count(*) FROM (SELECT "year" FROM silver_rows GROUP BY "year" HAVING '
                    "count(*) > 1)"
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "year") TO ? (FORMAT PARQUET, '
                        "COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {},
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [["year", "INTEGER"], ["value", "DOUBLE"]],
                    "rows": [[2020, 1.5], [2021, None]],
                    "canonical_sha256": (
                        "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "97144240aacaff717c21bd6eda6d52359191351bbc9742e0edd9275de410af6f"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"9acef36793826abdde3463aacf70ca93bf7c2b07ad649f2df814bb389f4a875d",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE"}],"dataset_id":"example.jsonl","format":'
                    '"jsonl","grain":["year"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95","rows":2,'
                    '"size_bytes":355,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"4b20bbf7b8beae04232983444734860af2b1e2a06fefc4be2ef36ff43d2'
                    'a76cd","size_bytes":53}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/97144240aacaff717c21bd6eda6d52359191351bbc9742e0edd9275de410"
                            "af6f.json"
                        ),
                        1014,
                    ],
                    [
                        (
                            "parquet/837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a"
                            "95.parquet"
                        ),
                        355,
                    ],
                ],
            },
        },
        "jsonstat": {
            "recipe_sha256": "684c176a249446977cdd28443157bcacf289b425b1f9c5992be8e18c0ca73c41",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.jsonstat",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "jsonstat",
                        "columns": [
                            {"name": "geo", "type": "VARCHAR", "nullable": False},
                            {"name": "time", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                            {"name": "status", "type": "VARCHAR", "nullable": True},
                        ],
                        "grain": ["geo", "time"],
                        "rows": 4,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "b47d01849babb5e69280afe9101f8c884e79f2b2cfab26222d4d0b5f87346e"
                                    "96"
                                ),
                                "size_bytes": 268,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "684c176a249446977cdd28443157bcacf289b425b1f9c5992be8e18c0ca73c41",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "geo", "nullable": False, "type": "VARCHAR"},
                            {"name": "time", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                            {"name": "status", "nullable": True, "type": "VARCHAR"},
                        ],
                        "dataset_id": "example.jsonstat",
                        "format": "jsonstat",
                        "grain": ["geo", "time"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 4,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "b47d01849babb5e69280afe9101f8c884e79f2b2cfab26222d4d0b5f87346e"
                                    "96"
                                ),
                                "size_bytes": 268,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, "
                        "format='newline_delimited', records=true, columns={'geo': 'VARCHAR', "
                        "'time': 'INTEGER', 'value': 'DOUBLE', 'status': 'VARCHAR'}, ignore_"
                        "errors=false)"
                    ),
                    ["<adapted 0>/0.jsonl"],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                (
                    'SELECT count(*) FROM silver_rows WHERE "geo" IS NULL OR "time" IS NULL OR NOT '
                    'isfinite("value")'
                ),
                (
                    'SELECT count(*) FROM (SELECT "geo", "time" FROM silver_rows GROUP BY "geo", '
                    '"time" HAVING count(*) > 1)'
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "geo", "time") TO ? (FORMAT '
                        "PARQUET, COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {
                        "0.jsonl": {
                            "text": (
                                '{"time": 2024, "geo": "PT", "value": 1.5, "status": '
                                'null}\n{"time": 2025, "geo": "PT", "value": 2.0, "status": '
                                '"p"}\n{"time": 2024, "geo": "ES", "value": null, "status": ":'
                                '"}\n{"time": 2025, "geo": "ES", "value": 4.0, "status": null}\n'
                            )
                        }
                    },
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [
                        ["geo", "VARCHAR"],
                        ["time", "INTEGER"],
                        ["value", "DOUBLE"],
                        ["status", "VARCHAR"],
                    ],
                    "rows": [
                        ["ES", 2024, None, ":"],
                        ["ES", 2025, 4.0, None],
                        ["PT", 2024, 1.5, None],
                        ["PT", 2025, 2.0, "p"],
                    ],
                    "canonical_sha256": (
                        "b3c6aee446a827cbf63ecc9c3b6b98661043ac7cb833dc6638dc79165d3fd00e"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "ed909747f36d618e0b0df129bdfd6a89eea40f35f256bd3aea4c3953147c51e6"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"684c176a249446977cdd28443157bcacf289b425b1f9c5992be8e18c0ca73c41",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    'e778cf3c94cd58f6bec6980dcc8fc12e42834d8a062cfb4b49a63e784ffc07be.parquet",'
                    '"columns":[{"name":"geo","nullable":false,"type":"VARCHAR"},{"name":"time",'
                    '"nullable":false,"type":"INTEGER"},{"name":"value","nullable":true,"type":'
                    '"DOUBLE"},{"name":"status","nullable":true,"type":"VARCHAR"}],"dataset_id":'
                    '"example.jsonstat","format":"jsonstat","grain":["geo","time"],"layer":'
                    '"silver","model_version":1,"parquet_sha256":'
                    '"e778cf3c94cd58f6bec6980dcc8fc12e42834d8a062cfb4b49a63e784ffc07be","rows":4,'
                    '"size_bytes":621,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"b47d01849babb5e69280afe9101f8c884e79f2b2cfab26222d4d0b5f873'
                    '46e96","size_bytes":268}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/ed909747f36d618e0b0df129bdfd6a89eea40f35f256bd3aea4c3953147c"
                            "51e6.json"
                        ),
                        1127,
                    ],
                    [
                        (
                            "parquet/e778cf3c94cd58f6bec6980dcc8fc12e42834d8a062cfb4b49a63e784ffc07"
                            "be.parquet"
                        ),
                        621,
                    ],
                ],
            },
        },
        "worldbank-json": {
            "recipe_sha256": "56c7ffad877b2e9e6aa77acee22f4bda729e1acac854b6a3b27e6960395012e0",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.worldbank",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "worldbank-json",
                        "columns": [
                            {"name": "indicator_id", "type": "VARCHAR", "nullable": False},
                            {"name": "indicator", "type": "VARCHAR", "nullable": False},
                            {"name": "country_id", "type": "VARCHAR", "nullable": False},
                            {"name": "country", "type": "VARCHAR", "nullable": False},
                            {"name": "countryiso3code", "type": "VARCHAR", "nullable": False},
                            {"name": "date", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                            {"name": "unit", "type": "VARCHAR", "nullable": True},
                            {"name": "obs_status", "type": "VARCHAR", "nullable": True},
                            {"name": "decimal", "type": "INTEGER", "nullable": True},
                        ],
                        "grain": ["indicator_id", "country_id", "date"],
                        "rows": 3,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "dee6e124ca1eb58a083b16b327579d836dd5ec8e7c8124136d22546a33f829"
                                    "1b"
                                ),
                                "size_bytes": 557,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-1",
                                "sha256": (
                                    "479fa6d3a25dee29d7d58241403efe09ba0f72f102e64c1dcedd47c290f1c8"
                                    "09"
                                ),
                                "size_bytes": 306,
                            },
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "56c7ffad877b2e9e6aa77acee22f4bda729e1acac854b6a3b27e6960395012e0",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "indicator_id", "nullable": False, "type": "VARCHAR"},
                            {"name": "indicator", "nullable": False, "type": "VARCHAR"},
                            {"name": "country_id", "nullable": False, "type": "VARCHAR"},
                            {"name": "country", "nullable": False, "type": "VARCHAR"},
                            {"name": "countryiso3code", "nullable": False, "type": "VARCHAR"},
                            {"name": "date", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                            {"name": "unit", "nullable": True, "type": "VARCHAR"},
                            {"name": "obs_status", "nullable": True, "type": "VARCHAR"},
                            {"name": "decimal", "nullable": True, "type": "INTEGER"},
                        ],
                        "dataset_id": "example.worldbank",
                        "format": "worldbank-json",
                        "grain": ["indicator_id", "country_id", "date"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 3,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "dee6e124ca1eb58a083b16b327579d836dd5ec8e7c8124136d22546a33f829"
                                    "1b"
                                ),
                                "size_bytes": 557,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-1",
                                "sha256": (
                                    "479fa6d3a25dee29d7d58241403efe09ba0f72f102e64c1dcedd47c290f1c8"
                                    "09"
                                ),
                                "size_bytes": 306,
                            },
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, "
                        "format='newline_delimited', records=true, columns={'indicator_id': "
                        "'VARCHAR', 'indicator': 'VARCHAR', 'country_id': 'VARCHAR', 'country': "
                        "'VARCHAR', 'countryiso3code': 'VARCHAR', 'date': 'INTEGER', 'value': "
                        "'DOUBLE', 'unit': 'VARCHAR', 'obs_status': 'VARCHAR', 'decimal': "
                        "'INTEGER'}, ignore_errors=false)"
                    ),
                    ["<adapted 0>/0.jsonl"],
                ],
                [
                    (
                        "INSERT INTO silver_rows SELECT * FROM read_json(?, format='newline_"
                        "delimited', records=true, columns={'indicator_id': 'VARCHAR', 'indicator':"
                        " 'VARCHAR', 'country_id': 'VARCHAR', 'country': 'VARCHAR', "
                        "'countryiso3code': 'VARCHAR', 'date': 'INTEGER', 'value': 'DOUBLE', "
                        "'unit': 'VARCHAR', 'obs_status': 'VARCHAR', 'decimal': 'INTEGER'}, ignore_"
                        "errors=false)"
                    ),
                    ["<adapted 0>/1.jsonl"],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                (
                    'SELECT count(*) FROM silver_rows WHERE "indicator_id" IS NULL OR "indicator" '
                    'IS NULL OR "country_id" IS NULL OR "country" IS NULL OR "countryiso3code" IS '
                    'NULL OR "date" IS NULL OR NOT isfinite("value")'
                ),
                (
                    'SELECT count(*) FROM (SELECT "indicator_id", "country_id", "date" FROM silver_'
                    'rows GROUP BY "indicator_id", "country_id", "date" HAVING count(*) > 1)'
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "indicator_id", "country_id", '
                        '"date") TO ? (FORMAT PARQUET, COMPRESSION zstd)'
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {
                        "0.jsonl": {
                            "text": (
                                '{"indicator_id": "NY.GDP.MKTP.CN", "indicator": "Indicator NY.GDP.'
                                'MKTP.CN", "country_id": "PT", "country": "Portugal", '
                                '"countryiso3code": "PRT", "date": 2025, "value": 300000000000.0, '
                                '"unit": null, "obs_status": null, "decimal": 0}\n{"indicator_id": '
                                '"NY.GDP.MKTP.CN", "indicator": "Indicator NY.GDP.MKTP.CN", '
                                '"country_id": "PT", "country": "Portugal", "countryiso3code": '
                                '"PRT", "date": 2024, "value": 290000000000.0, "unit": null, "obs_'
                                'status": null, "decimal": 0}\n'
                            )
                        },
                        "1.jsonl": {
                            "text": (
                                '{"indicator_id": "SP.POP.TOTL", "indicator": "Indicator SP.POP.'
                                'TOTL", "country_id": "PT", "country": "Portugal", '
                                '"countryiso3code": "PRT", "date": 2025, "value": null, "unit": '
                                'null, "obs_status": null, "decimal": 0}\n'
                            )
                        },
                    },
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [
                        ["indicator_id", "VARCHAR"],
                        ["indicator", "VARCHAR"],
                        ["country_id", "VARCHAR"],
                        ["country", "VARCHAR"],
                        ["countryiso3code", "VARCHAR"],
                        ["date", "INTEGER"],
                        ["value", "DOUBLE"],
                        ["unit", "VARCHAR"],
                        ["obs_status", "VARCHAR"],
                        ["decimal", "INTEGER"],
                    ],
                    "rows": [
                        [
                            "NY.GDP.MKTP.CN",
                            "Indicator NY.GDP.MKTP.CN",
                            "PT",
                            "Portugal",
                            "PRT",
                            2024,
                            290000000000.0,
                            None,
                            None,
                            0,
                        ],
                        [
                            "NY.GDP.MKTP.CN",
                            "Indicator NY.GDP.MKTP.CN",
                            "PT",
                            "Portugal",
                            "PRT",
                            2025,
                            300000000000.0,
                            None,
                            None,
                            0,
                        ],
                        [
                            "SP.POP.TOTL",
                            "Indicator SP.POP.TOTL",
                            "PT",
                            "Portugal",
                            "PRT",
                            2025,
                            None,
                            None,
                            None,
                            0,
                        ],
                    ],
                    "canonical_sha256": (
                        "c45df224cb33c6d3a9bc046c694104c79654541bc0626eaefb59224e5d3b7940"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "0aad3f1511a6a12578f2ea7ea57a78709a9786f7d995d82eee0629b3324d27bf"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"56c7ffad877b2e9e6aa77acee22f4bda729e1acac854b6a3b27e6960395012e0",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '37b730f147a019a53f09bd48f0f0b393bd8ccbe1355dd519cc0f896fa16d9d16.parquet",'
                    '"columns":[{"name":"indicator_id","nullable":false,"type":"VARCHAR"},{"name":'
                    '"indicator","nullable":false,"type":"VARCHAR"},{"name":"country_id",'
                    '"nullable":false,"type":"VARCHAR"},{"name":"country","nullable":false,"type":'
                    '"VARCHAR"},{"name":"countryiso3code","nullable":false,"type":"VARCHAR"},'
                    '{"name":"date","nullable":false,"type":"INTEGER"},{"name":"value","nullable":'
                    'true,"type":"DOUBLE"},{"name":"unit","nullable":true,"type":"VARCHAR"},'
                    '{"name":"obs_status","nullable":true,"type":"VARCHAR"},{"name":"decimal",'
                    '"nullable":true,"type":"INTEGER"}],"dataset_id":"example.worldbank","format":'
                    '"worldbank-json","grain":["indicator_id","country_id","date"],"layer":'
                    '"silver","model_version":1,"parquet_sha256":'
                    '"37b730f147a019a53f09bd48f0f0b393bd8ccbe1355dd519cc0f896fa16d9d16","rows":3,'
                    '"size_bytes":1545,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"dee6e124ca1eb58a083b16b327579d836dd5ec8e7c8124136d22546a33f'
                    '8291b","size_bytes":557},{"dataset_id":"example","path":"datasets/example/raw/'
                    '0-1","sha256":"479fa6d3a25dee29d7d58241403efe09ba0f72f102e64c1dcedd47c290f1c80'
                    '9","size_bytes":306}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/0aad3f1511a6a12578f2ea7ea57a78709a9786f7d995d82eee0629b3324d"
                            "27bf.json"
                        ),
                        1648,
                    ],
                    [
                        (
                            "parquet/37b730f147a019a53f09bd48f0f0b393bd8ccbe1355dd519cc0f896fa16d9d"
                            "16.parquet"
                        ),
                        1545,
                    ],
                ],
            },
        },
        "sdmx-csv": {
            "recipe_sha256": "2ecbd45f8325cf91c1117268a5dd6217f9f78672a1bd147d725edf8f6d6fbd7f",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.sdmx",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "sdmx-csv",
                        "columns": [
                            {"name": "STRUCTURE", "type": "VARCHAR", "nullable": False},
                            {"name": "REF_AREA", "type": "VARCHAR", "nullable": False},
                            {"name": "MEASURE", "type": "VARCHAR", "nullable": False},
                            {"name": "TIME_PERIOD", "type": "INTEGER", "nullable": False},
                            {"name": "OBS_VALUE", "type": "DOUBLE", "nullable": False},
                        ],
                        "grain": ["REF_AREA", "MEASURE", "TIME_PERIOD"],
                        "rows": 2,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "b6a2aa8259ec320a157f0d3b1ac036638575206656d426d082bd22ec337a3d"
                                    "6d"
                                ),
                                "size_bytes": 210,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "2ecbd45f8325cf91c1117268a5dd6217f9f78672a1bd147d725edf8f6d6fbd7f",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "STRUCTURE", "nullable": False, "type": "VARCHAR"},
                            {"name": "REF_AREA", "nullable": False, "type": "VARCHAR"},
                            {"name": "MEASURE", "nullable": False, "type": "VARCHAR"},
                            {"name": "TIME_PERIOD", "nullable": False, "type": "INTEGER"},
                            {"name": "OBS_VALUE", "nullable": False, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.sdmx",
                        "format": "sdmx-csv",
                        "grain": ["REF_AREA", "MEASURE", "TIME_PERIOD"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "b6a2aa8259ec320a157f0d3b1ac036638575206656d426d082bd22ec337a3d"
                                    "6d"
                                ),
                                "size_bytes": 210,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, "
                        "format='newline_delimited', records=true, columns={'STRUCTURE': 'VARCHAR',"
                        " 'REF_AREA': 'VARCHAR', 'MEASURE': 'VARCHAR', 'TIME_PERIOD': 'INTEGER', "
                        "'OBS_VALUE': 'DOUBLE'}, ignore_errors=false)"
                    ),
                    ["<adapted 0>/0.jsonl"],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                (
                    'SELECT count(*) FROM silver_rows WHERE "STRUCTURE" IS NULL OR "REF_AREA" IS '
                    'NULL OR "MEASURE" IS NULL OR "TIME_PERIOD" IS NULL OR "OBS_VALUE" IS NULL OR '
                    'NOT isfinite("OBS_VALUE")'
                ),
                (
                    'SELECT count(*) FROM (SELECT "REF_AREA", "MEASURE", "TIME_PERIOD" FROM silver_'
                    'rows GROUP BY "REF_AREA", "MEASURE", "TIME_PERIOD" HAVING count(*) > 1)'
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "REF_AREA", "MEASURE", "TIME_'
                        'PERIOD") TO ? (FORMAT PARQUET, COMPRESSION zstd)'
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {
                        "0.jsonl": {
                            "text": (
                                '{"STRUCTURE": "DATAFLOW", "REF_AREA": "PRT", "MEASURE": "EMP", '
                                '"TIME_PERIOD": 2024, "OBS_VALUE": 76.5}\n{"STRUCTURE": "DATAFLOW",'
                                ' "REF_AREA": "PRT", "MEASURE": "EMP", "TIME_PERIOD": 2025, "OBS_'
                                'VALUE": 77.0}\n'
                            )
                        }
                    },
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [
                        ["STRUCTURE", "VARCHAR"],
                        ["REF_AREA", "VARCHAR"],
                        ["MEASURE", "VARCHAR"],
                        ["TIME_PERIOD", "INTEGER"],
                        ["OBS_VALUE", "DOUBLE"],
                    ],
                    "rows": [
                        ["DATAFLOW", "PRT", "EMP", 2024, 76.5],
                        ["DATAFLOW", "PRT", "EMP", 2025, 77.0],
                    ],
                    "canonical_sha256": (
                        "b76dfb1c60a7bc95acdcc717d78659e6674b9a203bf866ca2872c11e71cefd68"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "638c26aa7c2eacc5f8374dcaa493b9027649fc8f41dfe3e9949a41d2fc960bff"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"2ecbd45f8325cf91c1117268a5dd6217f9f78672a1bd147d725edf8f6d6fbd7f",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    'b554f5d4cadbbbe3b3b27f3c8a67bdc98c5ec631106ddf7cfd4cb9e4a3cf8c7a.parquet",'
                    '"columns":[{"name":"STRUCTURE","nullable":false,"type":"VARCHAR"},{"name":'
                    '"REF_AREA","nullable":false,"type":"VARCHAR"},{"name":"MEASURE","nullable":'
                    'false,"type":"VARCHAR"},{"name":"TIME_PERIOD","nullable":false,"type":'
                    '"INTEGER"},{"name":"OBS_VALUE","nullable":false,"type":"DOUBLE"}],"dataset_'
                    'id":"example.sdmx","format":"sdmx-csv","grain":["REF_AREA","MEASURE","TIME_'
                    'PERIOD"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"b554f5d4cadbbbe3b3b27f3c8a67bdc98c5ec631106ddf7cfd4cb9e4a3cf8c7a","rows":2,'
                    '"size_bytes":783,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"b6a2aa8259ec320a157f0d3b1ac036638575206656d426d082bd22ec337'
                    'a3d6d","size_bytes":210}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/638c26aa7c2eacc5f8374dcaa493b9027649fc8f41dfe3e9949a41d2fc96"
                            "0bff.json"
                        ),
                        1219,
                    ],
                    [
                        (
                            "parquet/b554f5d4cadbbbe3b3b27f3c8a67bdc98c5ec631106ddf7cfd4cb9e4a3cf8c"
                            "7a.parquet"
                        ),
                        783,
                    ],
                ],
            },
        },
        "sdmx-csv, every digit of a BIGINT": {
            "recipe_sha256": "00f284782c2379ddd1f595c71618658d62322cd2e86e77b1752f34095eaa84e1",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.sdmx_counts",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "sdmx-csv",
                        "columns": [
                            {"name": "STRUCTURE", "type": "VARCHAR", "nullable": False},
                            {"name": "TIME_PERIOD", "type": "INTEGER", "nullable": False},
                            {"name": "OBS_VALUE", "type": "BIGINT", "nullable": False},
                        ],
                        "grain": ["TIME_PERIOD"],
                        "rows": 1,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "976d464642ecef2fbd739904e0e1cd278218fedfb9be61817bdad15c998a12"
                                    "94"
                                ),
                                "size_bytes": 74,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "00f284782c2379ddd1f595c71618658d62322cd2e86e77b1752f34095eaa84e1",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "STRUCTURE", "nullable": False, "type": "VARCHAR"},
                            {"name": "TIME_PERIOD", "nullable": False, "type": "INTEGER"},
                            {"name": "OBS_VALUE", "nullable": False, "type": "BIGINT"},
                        ],
                        "dataset_id": "example.sdmx_counts",
                        "format": "sdmx-csv",
                        "grain": ["TIME_PERIOD"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 1,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "976d464642ecef2fbd739904e0e1cd278218fedfb9be61817bdad15c998a12"
                                    "94"
                                ),
                                "size_bytes": 74,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, "
                        "format='newline_delimited', records=true, columns={'STRUCTURE': 'VARCHAR',"
                        " 'TIME_PERIOD': 'INTEGER', 'OBS_VALUE': 'BIGINT'}, ignore_errors=false)"
                    ),
                    ["<adapted 0>/0.jsonl"],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                (
                    'SELECT count(*) FROM silver_rows WHERE "STRUCTURE" IS NULL OR "TIME_PERIOD" '
                    'IS NULL OR "OBS_VALUE" IS NULL'
                ),
                (
                    'SELECT count(*) FROM (SELECT "TIME_PERIOD" FROM silver_rows GROUP BY "TIME_'
                    'PERIOD" HAVING count(*) > 1)'
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "TIME_PERIOD") TO ? (FORMAT '
                        "PARQUET, COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {
                        "0.jsonl": {
                            "text": (
                                '{"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": '
                                "9007199254740993}\n"
                            )
                        }
                    },
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [
                        ["STRUCTURE", "VARCHAR"],
                        ["TIME_PERIOD", "INTEGER"],
                        ["OBS_VALUE", "BIGINT"],
                    ],
                    "rows": [["DATAFLOW", 2024, 9007199254740993]],
                    "canonical_sha256": (
                        "197399e913dd217101a79540490de02fd809a7f75220d96ff3bb8660a36bbc4b"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "570a0745d7d90073e9354f30595aee13e2fb98a41837542049fbff2a57d83a53"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"00f284782c2379ddd1f595c71618658d62322cd2e86e77b1752f34095eaa84e1",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '70edc5dda413982a2757b82b6007ae6d8a506b593fbdabeb24ed5f17dc030d57.parquet",'
                    '"columns":[{"name":"STRUCTURE","nullable":false,"type":"VARCHAR"},{"name":'
                    '"TIME_PERIOD","nullable":false,"type":"INTEGER"},{"name":"OBS_VALUE",'
                    '"nullable":false,"type":"BIGINT"}],"dataset_id":"example.sdmx_counts",'
                    '"format":"sdmx-csv","grain":["TIME_PERIOD"],"layer":"silver","model_version":'
                    '1,"parquet_sha256":"70edc5dda413982a2757b82b6007ae6d8a506b593fbdabeb24ed5f17dc'
                    '030d57","rows":1,"size_bytes":513,"sources":[{"dataset_id":"example","path":'
                    '"datasets/example/raw/0-0","sha256":"976d464642ecef2fbd739904e0e1cd278218fedfb'
                    '9be61817bdad15c998a1294","size_bytes":74}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/570a0745d7d90073e9354f30595aee13e2fb98a41837542049fbff2a57d8"
                            "3a53.json"
                        ),
                        1097,
                    ],
                    [
                        (
                            "parquet/70edc5dda413982a2757b82b6007ae6d8a506b593fbdabeb24ed5f17dc030d"
                            "57.parquet"
                        ),
                        513,
                    ],
                ],
            },
        },
        "json, every type": {
            "recipe_sha256": "df1fa6cfe5fdc99da98a9ee0e1b75296561bb9a5d5bde4ede4b5d3dc4949d5dc",
            "receipt": {
                "manifest_sha256": "<manifest>",
                "manifest": "manifests/<manifest>.json",
                "table_count": 1,
                "tables": [
                    {
                        "dataset_id": "example.typed",
                        "layer": "silver",
                        "model_version": 1,
                        "format": "json",
                        "columns": [
                            {"name": "id", "type": "VARCHAR", "nullable": False},
                            {"name": "count", "type": "BIGINT", "nullable": False},
                            {"name": "small", "type": "INTEGER", "nullable": False},
                            {"name": "ratio", "type": "DOUBLE", "nullable": False},
                            {"name": "flag", "type": "BOOLEAN", "nullable": False},
                            {"name": "day", "type": "DATE", "nullable": False},
                            {"name": "at", "type": "TIMESTAMP", "nullable": False},
                            {"name": "note", "type": "VARCHAR", "nullable": True},
                        ],
                        "grain": ["id"],
                        "rows": 2,
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "0816a0a804aa472e54693338560da8691c762b72dabe08eebd751636887d2f"
                                    "ef"
                                ),
                                "size_bytes": 310,
                            }
                        ],
                        "parquet_sha256": "<parquet 0>",
                        "size_bytes": "<size of parquet 0>",
                        "artifact": "parquet/<parquet 0>.parquet",
                    }
                ],
            },
            "manifest": {
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "engine_version": "<SELECT version()>",
                "family": "generic-silver",
                "inventory_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "recipe_sha256": "df1fa6cfe5fdc99da98a9ee0e1b75296561bb9a5d5bde4ede4b5d3dc4949d5dc",
                "registry": {
                    "commit": "0123456789abcdef0123456789abcdef01234567",
                    "repository": "DiogoRibeiro7/data",
                },
                "schema_version": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "id", "nullable": False, "type": "VARCHAR"},
                            {"name": "count", "nullable": False, "type": "BIGINT"},
                            {"name": "small", "nullable": False, "type": "INTEGER"},
                            {"name": "ratio", "nullable": False, "type": "DOUBLE"},
                            {"name": "flag", "nullable": False, "type": "BOOLEAN"},
                            {"name": "day", "nullable": False, "type": "DATE"},
                            {"name": "at", "nullable": False, "type": "TIMESTAMP"},
                            {"name": "note", "nullable": True, "type": "VARCHAR"},
                        ],
                        "dataset_id": "example.typed",
                        "format": "json",
                        "grain": ["id"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0-0",
                                "sha256": (
                                    "0816a0a804aa472e54693338560da8691c762b72dabe08eebd751636887d2f"
                                    "ef"
                                ),
                                "size_bytes": 310,
                            }
                        ],
                    }
                ],
            },
            "checks": {
                "the identity is the SHA-256 of the manifest bytes": True,
                "the manifest is sorted compact JSON and a newline": True,
                "the receipt names the manifest": True,
                "the receipt's tables are the manifest's": True,
                "each artifact is named by its SHA-256 and has its size": True,
                "the engine version is DuckDB's version()": True,
                "every temporary directory is removed": True,
                "a replay returns the same receipt": True,
                "a replay writes nothing new": True,
            },
            "statements": [
                "SET autoinstall_known_extensions = false",
                "SET threads = 1",
                "SELECT version()",
                "DROP TABLE IF EXISTS silver_rows",
                [
                    (
                        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, "
                        "format='array', records=true, columns={'id': 'VARCHAR', 'count': 'BIGINT',"
                        " 'small': 'INTEGER', 'ratio': 'DOUBLE', 'flag': 'BOOLEAN', 'day': 'DATE', "
                        "'at': 'TIMESTAMP', 'note': 'VARCHAR'}, ignore_errors=false)"
                    ),
                    [
                        (
                            "<cache>/sha256/0816a0a804aa472e54693338560da8691c762b72dabe08eebd75163"
                            "6887d2fef"
                        )
                    ],
                ],
                "DESCRIBE silver_rows",
                "SELECT count(*) FROM silver_rows",
                (
                    'SELECT count(*) FROM silver_rows WHERE "id" IS NULL OR "count" IS NULL OR '
                    '"small" IS NULL OR "ratio" IS NULL OR "flag" IS NULL OR "day" IS NULL OR "at" '
                    'IS NULL OR NOT isfinite("ratio")'
                ),
                (
                    'SELECT count(*) FROM (SELECT "id" FROM silver_rows GROUP BY "id" HAVING count('
                    "*) > 1)"
                ),
                [
                    (
                        'COPY (SELECT * FROM silver_rows ORDER BY "id") TO ? (FORMAT PARQUET, '
                        "COMPRESSION zstd)"
                    ),
                    ["<stage>/0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM "
                        "read_parquet(?))"
                    ),
                    ["<stage>/0.parquet"],
                ],
                [
                    (
                        "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * "
                        "FROM silver_rows)"
                    ),
                    ["<stage>/0.parquet"],
                ],
            ],
            "temporary directories": [
                {
                    "label": "<adapted 0>",
                    "options": {},
                    "parent": "<system temporary>",
                    "name": "tmp<random>",
                    "files": {},
                },
                {
                    "label": "<stage>",
                    "options": {"dir": "<output>"},
                    "parent": "<output>",
                    "name": "tmp<random>",
                    "files": {
                        "0.parquet": {"sha256": "<parquet 0>"},
                        "manifest.json": {"sha256": "<manifest>"},
                    },
                },
            ],
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "tables": [
                {
                    "schema": [
                        ["id", "VARCHAR"],
                        ["count", "BIGINT"],
                        ["small", "INTEGER"],
                        ["ratio", "DOUBLE"],
                        ["flag", "BOOLEAN"],
                        ["day", "DATE"],
                        ["at", "TIMESTAMP"],
                        ["note", "VARCHAR"],
                    ],
                    "rows": [
                        [
                            "a",
                            9007199254740993,
                            -7,
                            0.1,
                            True,
                            "date 2024-02-29",
                            "datetime 2024-02-29T12:34:56.123456",
                            None,
                        ],
                        [
                            "b",
                            0,
                            0,
                            -2.5e-10,
                            False,
                            "date 1999-12-31",
                            "datetime 1999-12-31T23:59:59",
                            "\xc9vora",
                        ],
                    ],
                    "canonical_sha256": (
                        "9f3cc54fd991243ae5daa921f3bfa3f75362f4116fb44228f2c97c897af7cbb5"
                    ),
                }
            ],
            "with DuckDB 2.0.1": {
                "manifest_sha256": (
                    "313f25d6d4a9aa9444a54590ad44a70d3d6a4633dd5b39a4cfb2527a6222def2"
                ),
                "manifest": (
                    '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                    'ccccc","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                    'sha256":"df1fa6cfe5fdc99da98a9ee0e1b75296561bb9a5d5bde4ede4b5d3dc4949d5dc",'
                    '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                    '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                    '81b2151c41437a688d9affa81bb6bc3157d5619f687af0d95265f4c6710ab22f.parquet",'
                    '"columns":[{"name":"id","nullable":false,"type":"VARCHAR"},{"name":"count",'
                    '"nullable":false,"type":"BIGINT"},{"name":"small","nullable":false,"type":'
                    '"INTEGER"},{"name":"ratio","nullable":false,"type":"DOUBLE"},{"name":"flag",'
                    '"nullable":false,"type":"BOOLEAN"},{"name":"day","nullable":false,"type":'
                    '"DATE"},{"name":"at","nullable":false,"type":"TIMESTAMP"},{"name":"note",'
                    '"nullable":true,"type":"VARCHAR"}],"dataset_id":"example.typed","format":'
                    '"json","grain":["id"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"81b2151c41437a688d9affa81bb6bc3157d5619f687af0d95265f4c6710ab22f","rows":2,'
                    '"size_bytes":1097,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/0-0","sha256":"0816a0a804aa472e54693338560da8691c762b72dabe08eebd751636887'
                    'd2fef","size_bytes":310}]}]}\n'
                ),
                "output": [
                    [
                        (
                            "manifests/313f25d6d4a9aa9444a54590ad44a70d3d6a4633dd5b39a4cfb2527a6222"
                            "def2.json"
                        ),
                        1308,
                    ],
                    [
                        (
                            "parquet/81b2151c41437a688d9affa81bb6bc3157d5619f687af0d95265f4c6710ab2"
                            "2f.parquet"
                        ),
                        1097,
                    ],
                ],
            },
        },
    },
    "batch": {
        "recipe_sha256": "d17f20054f02a46c6e081cdfad4d9863ffb15d41f8128aa291698faa76291251",
        "receipt": {
            "manifest_sha256": "<manifest>",
            "manifest": "manifests/<manifest>.json",
            "table_count": 4,
            "tables": [
                {
                    "dataset_id": "example.csv",
                    "layer": "silver",
                    "model_version": 1,
                    "format": "csv",
                    "columns": [
                        {"name": "year", "type": "INTEGER", "nullable": False},
                        {"name": "value", "type": "DOUBLE", "nullable": True},
                    ],
                    "grain": ["year"],
                    "rows": 2,
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/0-0",
                            "sha256": (
                                "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a"
                            ),
                            "size_bytes": 20,
                        },
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/0-1",
                            "sha256": (
                                "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268"
                            ),
                            "size_bytes": 17,
                        },
                    ],
                    "parquet_sha256": "<parquet 0>",
                    "size_bytes": "<size of parquet 0>",
                    "artifact": "parquet/<parquet 0>.parquet",
                },
                {
                    "dataset_id": "example.jsonstat",
                    "layer": "silver",
                    "model_version": 1,
                    "format": "jsonstat",
                    "columns": [
                        {"name": "geo", "type": "VARCHAR", "nullable": False},
                        {"name": "time", "type": "INTEGER", "nullable": False},
                        {"name": "value", "type": "DOUBLE", "nullable": True},
                        {"name": "status", "type": "VARCHAR", "nullable": True},
                    ],
                    "grain": ["geo", "time"],
                    "rows": 4,
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/1-0",
                            "sha256": (
                                "b47d01849babb5e69280afe9101f8c884e79f2b2cfab26222d4d0b5f87346e96"
                            ),
                            "size_bytes": 268,
                        }
                    ],
                    "parquet_sha256": "<parquet 1>",
                    "size_bytes": "<size of parquet 1>",
                    "artifact": "parquet/<parquet 1>.parquet",
                },
                {
                    "dataset_id": "example.worldbank",
                    "layer": "silver",
                    "model_version": 1,
                    "format": "worldbank-json",
                    "columns": [
                        {"name": "indicator_id", "type": "VARCHAR", "nullable": False},
                        {"name": "indicator", "type": "VARCHAR", "nullable": False},
                        {"name": "country_id", "type": "VARCHAR", "nullable": False},
                        {"name": "country", "type": "VARCHAR", "nullable": False},
                        {"name": "countryiso3code", "type": "VARCHAR", "nullable": False},
                        {"name": "date", "type": "INTEGER", "nullable": False},
                        {"name": "value", "type": "DOUBLE", "nullable": True},
                        {"name": "unit", "type": "VARCHAR", "nullable": True},
                        {"name": "obs_status", "type": "VARCHAR", "nullable": True},
                        {"name": "decimal", "type": "INTEGER", "nullable": True},
                    ],
                    "grain": ["indicator_id", "country_id", "date"],
                    "rows": 3,
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/2-0",
                            "sha256": (
                                "dee6e124ca1eb58a083b16b327579d836dd5ec8e7c8124136d22546a33f8291b"
                            ),
                            "size_bytes": 557,
                        },
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/2-1",
                            "sha256": (
                                "479fa6d3a25dee29d7d58241403efe09ba0f72f102e64c1dcedd47c290f1c809"
                            ),
                            "size_bytes": 306,
                        },
                    ],
                    "parquet_sha256": "<parquet 2>",
                    "size_bytes": "<size of parquet 2>",
                    "artifact": "parquet/<parquet 2>.parquet",
                },
                {
                    "dataset_id": "example.typed",
                    "layer": "silver",
                    "model_version": 1,
                    "format": "json",
                    "columns": [
                        {"name": "id", "type": "VARCHAR", "nullable": False},
                        {"name": "count", "type": "BIGINT", "nullable": False},
                        {"name": "small", "type": "INTEGER", "nullable": False},
                        {"name": "ratio", "type": "DOUBLE", "nullable": False},
                        {"name": "flag", "type": "BOOLEAN", "nullable": False},
                        {"name": "day", "type": "DATE", "nullable": False},
                        {"name": "at", "type": "TIMESTAMP", "nullable": False},
                        {"name": "note", "type": "VARCHAR", "nullable": True},
                    ],
                    "grain": ["id"],
                    "rows": 2,
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/3-0",
                            "sha256": (
                                "0816a0a804aa472e54693338560da8691c762b72dabe08eebd751636887d2fef"
                            ),
                            "size_bytes": 310,
                        }
                    ],
                    "parquet_sha256": "<parquet 3>",
                    "size_bytes": "<size of parquet 3>",
                    "artifact": "parquet/<parquet 3>.parquet",
                },
            ],
        },
        "manifest": {
            "catalog_sha256": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
            "engine_version": "<SELECT version()>",
            "family": "generic-silver",
            "inventory_sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "recipe_sha256": "d17f20054f02a46c6e081cdfad4d9863ffb15d41f8128aa291698faa76291251",
            "registry": {
                "commit": "0123456789abcdef0123456789abcdef01234567",
                "repository": "DiogoRibeiro7/data",
            },
            "schema_version": 1,
            "tables": [
                {
                    "artifact": "parquet/<parquet 0>.parquet",
                    "columns": [
                        {"name": "year", "nullable": False, "type": "INTEGER"},
                        {"name": "value", "nullable": True, "type": "DOUBLE"},
                    ],
                    "dataset_id": "example.csv",
                    "format": "csv",
                    "grain": ["year"],
                    "layer": "silver",
                    "model_version": 1,
                    "parquet_sha256": "<parquet 0>",
                    "rows": 2,
                    "size_bytes": "<size of parquet 0>",
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/0-0",
                            "sha256": (
                                "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a"
                            ),
                            "size_bytes": 20,
                        },
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/0-1",
                            "sha256": (
                                "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268"
                            ),
                            "size_bytes": 17,
                        },
                    ],
                },
                {
                    "artifact": "parquet/<parquet 1>.parquet",
                    "columns": [
                        {"name": "geo", "nullable": False, "type": "VARCHAR"},
                        {"name": "time", "nullable": False, "type": "INTEGER"},
                        {"name": "value", "nullable": True, "type": "DOUBLE"},
                        {"name": "status", "nullable": True, "type": "VARCHAR"},
                    ],
                    "dataset_id": "example.jsonstat",
                    "format": "jsonstat",
                    "grain": ["geo", "time"],
                    "layer": "silver",
                    "model_version": 1,
                    "parquet_sha256": "<parquet 1>",
                    "rows": 4,
                    "size_bytes": "<size of parquet 1>",
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/1-0",
                            "sha256": (
                                "b47d01849babb5e69280afe9101f8c884e79f2b2cfab26222d4d0b5f87346e96"
                            ),
                            "size_bytes": 268,
                        }
                    ],
                },
                {
                    "artifact": "parquet/<parquet 2>.parquet",
                    "columns": [
                        {"name": "indicator_id", "nullable": False, "type": "VARCHAR"},
                        {"name": "indicator", "nullable": False, "type": "VARCHAR"},
                        {"name": "country_id", "nullable": False, "type": "VARCHAR"},
                        {"name": "country", "nullable": False, "type": "VARCHAR"},
                        {"name": "countryiso3code", "nullable": False, "type": "VARCHAR"},
                        {"name": "date", "nullable": False, "type": "INTEGER"},
                        {"name": "value", "nullable": True, "type": "DOUBLE"},
                        {"name": "unit", "nullable": True, "type": "VARCHAR"},
                        {"name": "obs_status", "nullable": True, "type": "VARCHAR"},
                        {"name": "decimal", "nullable": True, "type": "INTEGER"},
                    ],
                    "dataset_id": "example.worldbank",
                    "format": "worldbank-json",
                    "grain": ["indicator_id", "country_id", "date"],
                    "layer": "silver",
                    "model_version": 1,
                    "parquet_sha256": "<parquet 2>",
                    "rows": 3,
                    "size_bytes": "<size of parquet 2>",
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/2-0",
                            "sha256": (
                                "dee6e124ca1eb58a083b16b327579d836dd5ec8e7c8124136d22546a33f8291b"
                            ),
                            "size_bytes": 557,
                        },
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/2-1",
                            "sha256": (
                                "479fa6d3a25dee29d7d58241403efe09ba0f72f102e64c1dcedd47c290f1c809"
                            ),
                            "size_bytes": 306,
                        },
                    ],
                },
                {
                    "artifact": "parquet/<parquet 3>.parquet",
                    "columns": [
                        {"name": "id", "nullable": False, "type": "VARCHAR"},
                        {"name": "count", "nullable": False, "type": "BIGINT"},
                        {"name": "small", "nullable": False, "type": "INTEGER"},
                        {"name": "ratio", "nullable": False, "type": "DOUBLE"},
                        {"name": "flag", "nullable": False, "type": "BOOLEAN"},
                        {"name": "day", "nullable": False, "type": "DATE"},
                        {"name": "at", "nullable": False, "type": "TIMESTAMP"},
                        {"name": "note", "nullable": True, "type": "VARCHAR"},
                    ],
                    "dataset_id": "example.typed",
                    "format": "json",
                    "grain": ["id"],
                    "layer": "silver",
                    "model_version": 1,
                    "parquet_sha256": "<parquet 3>",
                    "rows": 2,
                    "size_bytes": "<size of parquet 3>",
                    "sources": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/3-0",
                            "sha256": (
                                "0816a0a804aa472e54693338560da8691c762b72dabe08eebd751636887d2fef"
                            ),
                            "size_bytes": 310,
                        }
                    ],
                },
            ],
        },
        "checks": {
            "the identity is the SHA-256 of the manifest bytes": True,
            "the manifest is sorted compact JSON and a newline": True,
            "the receipt names the manifest": True,
            "the receipt's tables are the manifest's": True,
            "each artifact is named by its SHA-256 and has its size": True,
            "the engine version is DuckDB's version()": True,
            "every temporary directory is removed": True,
            "a replay returns the same receipt": True,
            "a replay writes nothing new": True,
        },
        "statements": [
            "SET autoinstall_known_extensions = false",
            "SET threads = 1",
            "SELECT version()",
            "DROP TABLE IF EXISTS silver_rows",
            [
                (
                    "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_csv(?, header=true, auto_"
                    "detect=false, columns={'year': 'INTEGER', 'value': 'DOUBLE'}, delim=',', "
                    "compression='none', strict_mode=true, ignore_errors=false)"
                ),
                [
                    (
                        "<cache>/sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de84604"
                        "75c8a"
                    )
                ],
            ],
            [
                (
                    "INSERT INTO silver_rows SELECT * FROM read_csv(?, header=true, auto_"
                    "detect=false, columns={'year': 'INTEGER', 'value': 'DOUBLE'}, delim=',', "
                    "compression='none', strict_mode=true, ignore_errors=false)"
                ),
                [
                    (
                        "<cache>/sha256/9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a"
                        "92268"
                    )
                ],
            ],
            "DESCRIBE silver_rows",
            "SELECT count(*) FROM silver_rows",
            'SELECT count(*) FROM silver_rows WHERE "year" IS NULL OR NOT isfinite("value")',
            (
                'SELECT count(*) FROM (SELECT "year" FROM silver_rows GROUP BY "year" HAVING count('
                "*) > 1)"
            ),
            [
                (
                    'COPY (SELECT * FROM silver_rows ORDER BY "year") TO ? (FORMAT PARQUET, '
                    "COMPRESSION zstd)"
                ),
                ["<stage>/0.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage>/0.parquet"]],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM read_"
                    "parquet(?))"
                ),
                ["<stage>/0.parquet"],
            ],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM "
                    "silver_rows)"
                ),
                ["<stage>/0.parquet"],
            ],
            "DROP TABLE IF EXISTS silver_rows",
            [
                (
                    "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, format='newline_"
                    "delimited', records=true, columns={'geo': 'VARCHAR', 'time': 'INTEGER', "
                    "'value': 'DOUBLE', 'status': 'VARCHAR'}, ignore_errors=false)"
                ),
                ["<adapted 1>/0.jsonl"],
            ],
            "DESCRIBE silver_rows",
            "SELECT count(*) FROM silver_rows",
            (
                'SELECT count(*) FROM silver_rows WHERE "geo" IS NULL OR "time" IS NULL OR NOT '
                'isfinite("value")'
            ),
            (
                'SELECT count(*) FROM (SELECT "geo", "time" FROM silver_rows GROUP BY "geo", '
                '"time" HAVING count(*) > 1)'
            ),
            [
                (
                    'COPY (SELECT * FROM silver_rows ORDER BY "geo", "time") TO ? (FORMAT PARQUET, '
                    "COMPRESSION zstd)"
                ),
                ["<stage>/1.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage>/1.parquet"]],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM read_"
                    "parquet(?))"
                ),
                ["<stage>/1.parquet"],
            ],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM "
                    "silver_rows)"
                ),
                ["<stage>/1.parquet"],
            ],
            "DROP TABLE IF EXISTS silver_rows",
            [
                (
                    "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, format='newline_"
                    "delimited', records=true, columns={'indicator_id': 'VARCHAR', 'indicator': "
                    "'VARCHAR', 'country_id': 'VARCHAR', 'country': 'VARCHAR', 'countryiso3code': "
                    "'VARCHAR', 'date': 'INTEGER', 'value': 'DOUBLE', 'unit': 'VARCHAR', 'obs_"
                    "status': 'VARCHAR', 'decimal': 'INTEGER'}, ignore_errors=false)"
                ),
                ["<adapted 2>/0.jsonl"],
            ],
            [
                (
                    "INSERT INTO silver_rows SELECT * FROM read_json(?, format='newline_delimited',"
                    " records=true, columns={'indicator_id': 'VARCHAR', 'indicator': 'VARCHAR', "
                    "'country_id': 'VARCHAR', 'country': 'VARCHAR', 'countryiso3code': 'VARCHAR', "
                    "'date': 'INTEGER', 'value': 'DOUBLE', 'unit': 'VARCHAR', 'obs_status': "
                    "'VARCHAR', 'decimal': 'INTEGER'}, ignore_errors=false)"
                ),
                ["<adapted 2>/1.jsonl"],
            ],
            "DESCRIBE silver_rows",
            "SELECT count(*) FROM silver_rows",
            (
                'SELECT count(*) FROM silver_rows WHERE "indicator_id" IS NULL OR "indicator" IS '
                'NULL OR "country_id" IS NULL OR "country" IS NULL OR "countryiso3code" IS NULL OR '
                '"date" IS NULL OR NOT isfinite("value")'
            ),
            (
                'SELECT count(*) FROM (SELECT "indicator_id", "country_id", "date" FROM silver_'
                'rows GROUP BY "indicator_id", "country_id", "date" HAVING count(*) > 1)'
            ),
            [
                (
                    'COPY (SELECT * FROM silver_rows ORDER BY "indicator_id", "country_id", '
                    '"date") TO ? (FORMAT PARQUET, COMPRESSION zstd)'
                ),
                ["<stage>/2.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage>/2.parquet"]],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM read_"
                    "parquet(?))"
                ),
                ["<stage>/2.parquet"],
            ],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM "
                    "silver_rows)"
                ),
                ["<stage>/2.parquet"],
            ],
            "DROP TABLE IF EXISTS silver_rows",
            [
                (
                    "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_json(?, format='array', "
                    "records=true, columns={'id': 'VARCHAR', 'count': 'BIGINT', 'small': 'INTEGER',"
                    " 'ratio': 'DOUBLE', 'flag': 'BOOLEAN', 'day': 'DATE', 'at': 'TIMESTAMP', "
                    "'note': 'VARCHAR'}, ignore_errors=false)"
                ),
                [
                    (
                        "<cache>/sha256/0816a0a804aa472e54693338560da8691c762b72dabe08eebd751636887"
                        "d2fef"
                    )
                ],
            ],
            "DESCRIBE silver_rows",
            "SELECT count(*) FROM silver_rows",
            (
                'SELECT count(*) FROM silver_rows WHERE "id" IS NULL OR "count" IS NULL OR "small" '
                'IS NULL OR "ratio" IS NULL OR "flag" IS NULL OR "day" IS NULL OR "at" IS NULL OR '
                'NOT isfinite("ratio")'
            ),
            'SELECT count(*) FROM (SELECT "id" FROM silver_rows GROUP BY "id" HAVING count(*) > 1)',
            [
                (
                    'COPY (SELECT * FROM silver_rows ORDER BY "id") TO ? (FORMAT PARQUET, '
                    "COMPRESSION zstd)"
                ),
                ["<stage>/3.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage>/3.parquet"]],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM read_"
                    "parquet(?))"
                ),
                ["<stage>/3.parquet"],
            ],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM "
                    "silver_rows)"
                ),
                ["<stage>/3.parquet"],
            ],
        ],
        "temporary directories": [
            {
                "label": "<adapted 0>",
                "options": {},
                "parent": "<system temporary>",
                "name": "tmp<random>",
                "files": {},
            },
            {
                "label": "<adapted 1>",
                "options": {},
                "parent": "<system temporary>",
                "name": "tmp<random>",
                "files": {
                    "0.jsonl": {
                        "text": (
                            '{"time": 2024, "geo": "PT", "value": 1.5, "status": null}\n{"time": '
                            '2025, "geo": "PT", "value": 2.0, "status": "p"}\n{"time": 2024, "geo":'
                            ' "ES", "value": null, "status": ":"}\n{"time": 2025, "geo": "ES", '
                            '"value": 4.0, "status": null}\n'
                        )
                    }
                },
            },
            {
                "label": "<adapted 2>",
                "options": {},
                "parent": "<system temporary>",
                "name": "tmp<random>",
                "files": {
                    "0.jsonl": {
                        "text": (
                            '{"indicator_id": "NY.GDP.MKTP.CN", "indicator": "Indicator NY.GDP.'
                            'MKTP.CN", "country_id": "PT", "country": "Portugal", '
                            '"countryiso3code": "PRT", "date": 2025, "value": 300000000000.0, '
                            '"unit": null, "obs_status": null, "decimal": 0}\n{"indicator_id": "NY.'
                            'GDP.MKTP.CN", "indicator": "Indicator NY.GDP.MKTP.CN", "country_id": '
                            '"PT", "country": "Portugal", "countryiso3code": "PRT", "date": 2024, '
                            '"value": 290000000000.0, "unit": null, "obs_status": null, "decimal": '
                            "0}\n"
                        )
                    },
                    "1.jsonl": {
                        "text": (
                            '{"indicator_id": "SP.POP.TOTL", "indicator": "Indicator SP.POP.TOTL", '
                            '"country_id": "PT", "country": "Portugal", "countryiso3code": "PRT", '
                            '"date": 2025, "value": null, "unit": null, "obs_status": null, '
                            '"decimal": 0}\n'
                        )
                    },
                },
            },
            {
                "label": "<adapted 3>",
                "options": {},
                "parent": "<system temporary>",
                "name": "tmp<random>",
                "files": {},
            },
            {
                "label": "<stage>",
                "options": {"dir": "<output>"},
                "parent": "<output>",
                "name": "tmp<random>",
                "files": {
                    "0.parquet": {"sha256": "<parquet 0>"},
                    "1.parquet": {"sha256": "<parquet 1>"},
                    "2.parquet": {"sha256": "<parquet 2>"},
                    "3.parquet": {"sha256": "<parquet 3>"},
                    "manifest.json": {"sha256": "<manifest>"},
                },
            },
        ],
        "output": [
            "manifests/<manifest>.json",
            "parquet/<parquet 2>.parquet",
            "parquet/<parquet 3>.parquet",
            "parquet/<parquet 0>.parquet",
            "parquet/<parquet 1>.parquet",
        ],
        "tables": [
            {
                "schema": [["year", "INTEGER"], ["value", "DOUBLE"]],
                "rows": [[2020, 1.5], [2021, None]],
                "canonical_sha256": (
                    "e6df81b4f3b5fbf3567156d49f2f783d61f357ad6e2e2c64874bca250d846226"
                ),
            },
            {
                "schema": [
                    ["geo", "VARCHAR"],
                    ["time", "INTEGER"],
                    ["value", "DOUBLE"],
                    ["status", "VARCHAR"],
                ],
                "rows": [
                    ["ES", 2024, None, ":"],
                    ["ES", 2025, 4.0, None],
                    ["PT", 2024, 1.5, None],
                    ["PT", 2025, 2.0, "p"],
                ],
                "canonical_sha256": (
                    "b3c6aee446a827cbf63ecc9c3b6b98661043ac7cb833dc6638dc79165d3fd00e"
                ),
            },
            {
                "schema": [
                    ["indicator_id", "VARCHAR"],
                    ["indicator", "VARCHAR"],
                    ["country_id", "VARCHAR"],
                    ["country", "VARCHAR"],
                    ["countryiso3code", "VARCHAR"],
                    ["date", "INTEGER"],
                    ["value", "DOUBLE"],
                    ["unit", "VARCHAR"],
                    ["obs_status", "VARCHAR"],
                    ["decimal", "INTEGER"],
                ],
                "rows": [
                    [
                        "NY.GDP.MKTP.CN",
                        "Indicator NY.GDP.MKTP.CN",
                        "PT",
                        "Portugal",
                        "PRT",
                        2024,
                        290000000000.0,
                        None,
                        None,
                        0,
                    ],
                    [
                        "NY.GDP.MKTP.CN",
                        "Indicator NY.GDP.MKTP.CN",
                        "PT",
                        "Portugal",
                        "PRT",
                        2025,
                        300000000000.0,
                        None,
                        None,
                        0,
                    ],
                    [
                        "SP.POP.TOTL",
                        "Indicator SP.POP.TOTL",
                        "PT",
                        "Portugal",
                        "PRT",
                        2025,
                        None,
                        None,
                        None,
                        0,
                    ],
                ],
                "canonical_sha256": (
                    "c45df224cb33c6d3a9bc046c694104c79654541bc0626eaefb59224e5d3b7940"
                ),
            },
            {
                "schema": [
                    ["id", "VARCHAR"],
                    ["count", "BIGINT"],
                    ["small", "INTEGER"],
                    ["ratio", "DOUBLE"],
                    ["flag", "BOOLEAN"],
                    ["day", "DATE"],
                    ["at", "TIMESTAMP"],
                    ["note", "VARCHAR"],
                ],
                "rows": [
                    [
                        "a",
                        9007199254740993,
                        -7,
                        0.1,
                        True,
                        "date 2024-02-29",
                        "datetime 2024-02-29T12:34:56.123456",
                        None,
                    ],
                    [
                        "b",
                        0,
                        0,
                        -2.5e-10,
                        False,
                        "date 1999-12-31",
                        "datetime 1999-12-31T23:59:59",
                        "\xc9vora",
                    ],
                ],
                "canonical_sha256": (
                    "9f3cc54fd991243ae5daa921f3bfa3f75362f4116fb44228f2c97c897af7cbb5"
                ),
            },
        ],
        "with DuckDB 2.0.1": {
            "manifest_sha256": "cd93a2b8b9def1aa0faa1ac36cf554118beec1e5927b3a3ccf1cc4007ad07a63",
            "manifest": (
                '{"catalog_sha256":"ccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                'c","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","recipe_'
                'sha256":"d17f20054f02a46c6e081cdfad4d9863ffb15d41f8128aa291698faa76291251",'
                '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                '"DiogoRibeiro7/data"},"schema_version":1,"tables":[{"artifact":"parquet/'
                '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet",'
                '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value",'
                '"nullable":true,"type":"DOUBLE"}],"dataset_id":"example.csv","format":"csv",'
                '"grain":["year"],"layer":"silver","model_version":1,"parquet_sha256":'
                '"837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95","rows":2,"size_'
                'bytes":355,"sources":[{"dataset_id":"example","path":"datasets/example/raw/0-0",'
                '"sha256":"c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a","size_'
                'bytes":20},{"dataset_id":"example","path":"datasets/example/raw/0-1","sha256":'
                '"9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268","size_bytes":'
                '17}]},{"artifact":"parquet/e778cf3c94cd58f6bec6980dcc8fc12e42834d8a062cfb4b49a63e7'
                '84ffc07be.parquet","columns":[{"name":"geo","nullable":false,"type":"VARCHAR"},'
                '{"name":"time","nullable":false,"type":"INTEGER"},{"name":"value","nullable":true,'
                '"type":"DOUBLE"},{"name":"status","nullable":true,"type":"VARCHAR"}],"dataset_id":'
                '"example.jsonstat","format":"jsonstat","grain":["geo","time"],"layer":"silver",'
                '"model_version":1,"parquet_sha256":"e778cf3c94cd58f6bec6980dcc8fc12e42834d8a062cfb'
                '4b49a63e784ffc07be","rows":4,"size_bytes":621,"sources":[{"dataset_id":"example",'
                '"path":"datasets/example/raw/1-0","sha256":'
                '"b47d01849babb5e69280afe9101f8c884e79f2b2cfab26222d4d0b5f87346e96","size_bytes":'
                '268}]},{"artifact":"parquet/37b730f147a019a53f09bd48f0f0b393bd8ccbe1355dd519cc0f89'
                '6fa16d9d16.parquet","columns":[{"name":"indicator_id","nullable":false,"type":'
                '"VARCHAR"},{"name":"indicator","nullable":false,"type":"VARCHAR"},{"name":'
                '"country_id","nullable":false,"type":"VARCHAR"},{"name":"country","nullable":'
                'false,"type":"VARCHAR"},{"name":"countryiso3code","nullable":false,"type":'
                '"VARCHAR"},{"name":"date","nullable":false,"type":"INTEGER"},{"name":"value",'
                '"nullable":true,"type":"DOUBLE"},{"name":"unit","nullable":true,"type":"VARCHAR"},'
                '{"name":"obs_status","nullable":true,"type":"VARCHAR"},{"name":"decimal",'
                '"nullable":true,"type":"INTEGER"}],"dataset_id":"example.worldbank","format":'
                '"worldbank-json","grain":["indicator_id","country_id","date"],"layer":"silver",'
                '"model_version":1,"parquet_sha256":"37b730f147a019a53f09bd48f0f0b393bd8ccbe1355dd5'
                '19cc0f896fa16d9d16","rows":3,"size_bytes":1545,"sources":[{"dataset_id":"example",'
                '"path":"datasets/example/raw/2-0","sha256":'
                '"dee6e124ca1eb58a083b16b327579d836dd5ec8e7c8124136d22546a33f8291b","size_bytes":'
                '557},{"dataset_id":"example","path":"datasets/example/raw/2-1","sha256":'
                '"479fa6d3a25dee29d7d58241403efe09ba0f72f102e64c1dcedd47c290f1c809","size_bytes":'
                '306}]},{"artifact":"parquet/81b2151c41437a688d9affa81bb6bc3157d5619f687af0d95265f4'
                'c6710ab22f.parquet","columns":[{"name":"id","nullable":false,"type":"VARCHAR"},'
                '{"name":"count","nullable":false,"type":"BIGINT"},{"name":"small","nullable":'
                'false,"type":"INTEGER"},{"name":"ratio","nullable":false,"type":"DOUBLE"},{"name":'
                '"flag","nullable":false,"type":"BOOLEAN"},{"name":"day","nullable":false,"type":'
                '"DATE"},{"name":"at","nullable":false,"type":"TIMESTAMP"},{"name":"note",'
                '"nullable":true,"type":"VARCHAR"}],"dataset_id":"example.typed","format":"json",'
                '"grain":["id"],"layer":"silver","model_version":1,"parquet_sha256":'
                '"81b2151c41437a688d9affa81bb6bc3157d5619f687af0d95265f4c6710ab22f","rows":2,"size_'
                'bytes":1097,"sources":[{"dataset_id":"example","path":"datasets/example/raw/3-0",'
                '"sha256":"0816a0a804aa472e54693338560da8691c762b72dabe08eebd751636887d2fef","size_'
                'bytes":310}]}]}\n'
            ),
            "output": [
                [
                    (
                        "manifests/cd93a2b8b9def1aa0faa1ac36cf554118beec1e5927b3a3ccf1cc4007ad07a63"
                        ".json"
                    ),
                    3936,
                ],
                [
                    (
                        "parquet/37b730f147a019a53f09bd48f0f0b393bd8ccbe1355dd519cc0f896fa16d9d16."
                        "parquet"
                    ),
                    1545,
                ],
                [
                    (
                        "parquet/81b2151c41437a688d9affa81bb6bc3157d5619f687af0d95265f4c6710ab22f."
                        "parquet"
                    ),
                    1097,
                ],
                [
                    (
                        "parquet/837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95."
                        "parquet"
                    ),
                    355,
                ],
                [
                    (
                        "parquet/e778cf3c94cd58f6bec6980dcc8fc12e42834d8a062cfb4b49a63e784ffc07be."
                        "parquet"
                    ),
                    621,
                ],
            ],
        },
    },
    "quality": {
        "columns in another order": {
            "outcome": "raised CurationError: CSV header does not match the ordered recipe schema.",
            "output": [],
        },
        "duplicate grain": {
            "outcome": "raised CurationError: Duplicate natural grain.",
            "output": [],
        },
        "null in the grain": {
            "outcome": "raised CurationError: Nullability or finite-value quality gate failed.",
            "output": [],
        },
        "infinite value": {
            "outcome": "raised CurationError: Nullability or finite-value quality gate failed.",
            "output": [],
        },
        "one row of two": {
            "outcome": "raised CurationError: Empty table or unexpected row count.",
            "output": [],
        },
        "not a number": {"outcome": "raised duckdb.Error", "output": []},
        "a header only": {
            "outcome": "raised CurationError: Empty table or unexpected row count.",
            "output": [],
        },
        "an empty file": {
            "outcome": "raised CurationError: CSV header does not match the ordered recipe schema.",
            "output": [],
        },
        "a byte order mark": {
            "outcome": {"returned rows": [2]},
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "an unterminated quote": {"outcome": "raised duckdb.Error", "output": []},
        "an extra field": {"outcome": "raised duckdb.Error", "output": []},
        "nan": {
            "outcome": "raised CurationError: Nullability or finite-value quality gate failed.",
            "output": [],
        },
        "two files, one row each, duplicate grain": {
            "outcome": "raised CurationError: Duplicate natural grain.",
            "output": [],
        },
        "gzip expected": {
            "outcome": "raised BadGzipFile: Not a gzipped file (b'ye')",
            "output": [],
        },
        "parquet with another schema": {
            "outcome": "raised CurationError: Parquet source schema does not match the recipe.",
            "output": [],
        },
        "json missing a non-null field": {
            "outcome": "raised CurationError: Nullability or finite-value quality gate failed.",
            "output": [],
        },
        "json with a string year": {
            "outcome": {"returned rows": [2]},
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "jsonl given a json array": {"outcome": "raised duckdb.Error", "output": []},
        "jsonstat with an unknown status type": {
            "outcome": (
                "raised CurationError: JSON-stat status must be an object, an array or a string."
            ),
            "output": [],
        },
        "worldbank page two of two": {
            "outcome": "raised CurationError: World Bank response must be one complete page.",
            "output": [],
        },
        "sdmx-csv with a missing code column": {
            "outcome": (
                "raised CurationError: SDMX-CSV columns must be every code column, in file order."
            ),
            "output": [],
        },
    },
    "resolution": {
        "missing from the offline cache": {
            "outcome": "raised RawDataError: Raw object is not in the offline cache.",
            "output": [],
        },
        "corrupt in the cache": {
            "outcome": (
                "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin."
            ),
            "output": [],
        },
        "output inside the cache": {
            "outcome": "raised CurationError: Curated output must not overlap the raw cache.",
            "output": "<absent>",
        },
        "cache inside the output": {
            "outcome": "raised CurationError: Curated output must not overlap the raw cache.",
            "output": [
                "cache/sha256/61be37ab0cefa7545bc25a76a805911ebd85c54b610f6bc2723e0892d358c1fd",
                "corrupt/sha256/61be37ab0cefa7545bc25a76a805911ebd85c54b610f6bc2723e0892d358c1fd",
                "recipe.json",
            ],
        },
        "output is the cache": {
            "outcome": "raised CurationError: Curated output must not overlap the raw cache.",
            "output": ["sha256/61be37ab0cefa7545bc25a76a805911ebd85c54b610f6bc2723e0892d358c1fd"],
        },
        "output beside the cache": {
            "outcome": {"returned rows": [2]},
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
    },
    "existing_outputs": {
        "unchanged": {
            "changed": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "outcome": True,
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "artifact replaced by other bytes": {
            "changed": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "artifact replaced by a directory": {
            "changed": ["manifests/<manifest>.json"],
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "output": ["manifests/<manifest>.json"],
        },
        "artifact with a byte appended": {
            "changed": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "artifact replaced by an identical copy": {
            "changed": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "outcome": True,
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "artifact removed": {
            "changed": ["manifests/<manifest>.json"],
            "outcome": True,
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "manifest replaced by other bytes": {
            "changed": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "manifest replaced by an identical copy": {
            "changed": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "outcome": True,
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "manifest removed": {
            "changed": ["parquet/<parquet 0>.parquet"],
            "outcome": True,
            "output": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
        },
        "manifest replaced by a directory": {
            "changed": ["parquet/<parquet 0>.parquet"],
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "output": ["parquet/<parquet 0>.parquet"],
        },
    },
    "publish": {
        "new, in missing directories": {
            "outcome": None,
            "target": "staged bytes",
            "the target is the staged file": True,
        },
        "the same bytes": {
            "outcome": None,
            "target": "staged bytes",
            "the target is the staged file": False,
        },
        "other bytes of the same length": {
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "target": "staged BYTES",
            "the target is the staged file": False,
        },
        "other bytes": {
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "target": "other",
            "the target is the staged file": False,
        },
        "a directory": {
            "outcome": "raised CurationError: Existing immutable output is corrupt.",
            "target": "<not a file>",
            "the target is the staged file": False,
        },
    },
    "jsonstat": {
        "sparse values and status": [
            {"time": 2024, "geo": "PT", "value": 1.5, "status": None},
            {"time": 2025, "geo": "PT", "value": 2.0, "status": "p"},
            {"time": 2024, "geo": "ES", "value": None, "status": ":"},
            {"time": 2025, "geo": "ES", "value": 4.0, "status": None},
        ],
        "dense values": [
            {"time": 2024, "geo": "PT", "value": 1.0, "status": None},
            {"time": 2024, "geo": "ES", "value": 3.0, "status": None},
            {"time": 2025, "geo": "ES", "value": 4.0, "status": None},
        ],
        "dense status keeps status-only cells": [
            {"time": 2024, "geo": "PT", "value": 1.5, "status": None},
            {"time": 2024, "geo": "ES", "value": None, "status": ":"},
            {"time": 2025, "geo": "ES", "value": None, "status": "p"},
        ],
        "one status for every value": [
            {"time": 2024, "geo": "PT", "value": 1.5, "status": "e"},
            {"time": 2025, "geo": "ES", "value": 2.0, "status": "e"},
        ],
        "a status array of the wrong size": (
            "raised CurationError: JSON-stat status array does not match the cube size."
        ),
        "a status of another type": (
            "raised CurationError: JSON-stat status must be an object, an array or a string."
        ),
        "a value array of the wrong size": (
            "raised CurationError: JSON-stat value array does not match the cube size."
        ),
        "no values": "raised CurationError: JSON-stat values are missing.",
        "values as text": "raised CurationError: JSON-stat values are missing.",
        "values as numeric text": [
            {"time": 2024, "geo": "PT", "value": 1.5, "status": None},
            {"time": 2025, "geo": "PT", "value": -2.0, "status": None},
        ],
        "a boolean value": "raised CurationError: Adapted value does not match its declared type.",
        "an infinite value": (
            "raised CurationError: Adapted value does not match its declared type."
        ),
        "an integer beyond the float range": (
            "raised CurationError: Adapted value does not match its declared type."
        ),
        "a cell outside the cube": "raised CurationError: JSON-stat cell outside the cube.",
        "a status outside the cube": "raised CurationError: JSON-stat cell outside the cube.",
        "repeated keys": "raised CurationError: Provider response repeats a JSON object key.",
        "an object index with a repeated position": (
            "raised CurationError: JSON-stat category positions must be exactly 0..size-1."
        ),
        "an object index skipping a position": (
            "raised CurationError: JSON-stat category positions must be exactly 0..size-1."
        ),
        "an object index from one": (
            "raised CurationError: JSON-stat category positions must be exactly 0..size-1."
        ),
        "an object index with a boolean position": (
            "raised CurationError: JSON-stat category positions must be exactly 0..size-1."
        ),
        "an object index in reverse order": [
            {"time": 2024, "geo": "ES", "value": 1.0, "status": None}
        ],
        "a list index too short": (
            "raised CurationError: JSON-stat category index does not match the declared size."
        ),
        "a list index with a repeated code": (
            "raised CurationError: JSON-stat category index does not match the declared size."
        ),
        "a list index of numbers": [{"time": 2024, "geo": "1", "value": 1.0, "status": None}],
        "a label instead of an index": "raised CurationError: JSON-stat category index is missing.",
        "no category": "raised CurationError: JSON-stat dimension has no category.",
        "not a dataset": "raised CurationError: Expected a JSON-stat 2.0 dataset.",
        "version 1.0": "raised CurationError: Expected a JSON-stat 2.0 dataset.",
        "ids and sizes differ in length": "raised CurationError: Malformed JSON-stat dimensions.",
        "a size of zero": "raised CurationError: Malformed JSON-stat dimensions.",
        "a size as text": "raised CurationError: Malformed JSON-stat dimensions.",
        "an id not text": "raised CurationError: Malformed JSON-stat dimensions.",
        "dimensions not an object": "raised CurationError: Malformed JSON-stat dimensions.",
        "a list": "raised CurationError: Expected a JSON-stat 2.0 dataset.",
        "not JSON": "raised CurationError: Provider response is not valid UTF-8 JSON.",
        "not UTF-8": "raised CurationError: Provider response is not valid UTF-8 JSON.",
        "sparse key '01'": "raised CurationError: JSON-stat cell key is not a canonical position.",
        "sparse key '+1'": "raised CurationError: JSON-stat cell key is not a canonical position.",
        "sparse key '-1'": "raised CurationError: JSON-stat cell key is not a canonical position.",
        "sparse key '1.0'": "raised CurationError: JSON-stat cell key is not a canonical position.",
        "sparse key ' 1'": "raised CurationError: JSON-stat cell key is not a canonical position.",
        "sparse key '\u0661'": (
            "raised CurationError: JSON-stat cell key is not a canonical position."
        ),
        "one category given by its label": [{"geo": "PT", "value": 3.5, "status": None}],
        "columns not in dimension order": (
            "raised CurationError: JSON-stat columns must be the dimension ids, then value and "
            "status."
        ),
        "a dimension typed as text": [
            {"time": "2024", "geo": "PT", "value": 1.0, "status": None},
            {"time": "2024", "geo": "ES", "value": 3.0, "status": None},
            {"time": "2025", "geo": "ES", "value": 4.0, "status": None},
        ],
        "one byte over the size limit": (
            "raised CurationError: Provider response exceeds the adapter size limit."
        ),
        "exactly the size limit": [
            {"time": 2024, "geo": "PT", "value": 1.0, "status": None},
            {"time": 2024, "geo": "ES", "value": 3.0, "status": None},
            {"time": 2025, "geo": "ES", "value": 4.0, "status": None},
        ],
    },
    "world_bank": {
        "the lab's first page": [
            {
                "indicator_id": "NY.GDP.MKTP.CN",
                "indicator": "Indicator NY.GDP.MKTP.CN",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2025,
                "value": 300000000000.0,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            },
            {
                "indicator_id": "NY.GDP.MKTP.CN",
                "indicator": "Indicator NY.GDP.MKTP.CN",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2024,
                "value": 290000000000.0,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            },
        ],
        "the lab's second page": [
            {
                "indicator_id": "SP.POP.TOTL",
                "indicator": "Indicator SP.POP.TOTL",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2025,
                "value": None,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            }
        ],
        "page counts as decimal text": [
            {
                "indicator_id": "NY.GDP.MKTP.CN",
                "indicator": "Indicator NY.GDP.MKTP.CN",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2025,
                "value": 1.0,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            }
        ],
        "an empty page": [],
        "an integer date and a value as text": [
            {
                "indicator_id": "NY.GDP.MKTP.CN",
                "indicator": "Indicator NY.GDP.MKTP.CN",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2025,
                "value": 3.5,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            }
        ],
        "an integral float date": [
            {
                "indicator_id": "NY.GDP.MKTP.CN",
                "indicator": "Indicator NY.GDP.MKTP.CN",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2024,
                "value": 7.0,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            }
        ],
        "a date as decimal text": (
            "raised CurationError: Adapted value does not match its declared type."
        ),
        "a fractional decimal": (
            "raised CurationError: Adapted value does not match its declared type."
        ),
        "an integral float decimal": [
            {
                "indicator_id": "NY.GDP.MKTP.CN",
                "indicator": "Indicator NY.GDP.MKTP.CN",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2025,
                "value": 1.0,
                "unit": None,
                "obs_status": None,
                "decimal": 2,
            }
        ],
        "null indicator and country": [
            {
                "indicator_id": None,
                "indicator": None,
                "country_id": None,
                "country": None,
                "countryiso3code": "PRT",
                "date": 2025,
                "value": 1.0,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            }
        ],
        "a record not an object": "raised CurationError: Malformed World Bank record.",
        "records not a list": "raised CurationError: Expected a World Bank API v2 response.",
        "a header alone": "raised CurationError: Expected a World Bank API v2 response.",
        "a header not an object": "raised CurationError: Expected a World Bank API v2 response.",
        "an object": "raised CurationError: Expected a World Bank API v2 response.",
        "an error message": "raised CurationError: Expected a World Bank API v2 response.",
        "header page 2": "raised CurationError: World Bank response must be one complete page.",
        "header page '2'": "raised CurationError: World Bank response must be one complete page.",
        "header pages '01x'": (
            "raised CurationError: World Bank response has an invalid 'pages' field."
        ),
        "header total true": (
            "raised CurationError: World Bank response has an invalid 'total' field."
        ),
        "header page null": (
            "raised CurationError: World Bank response has an invalid 'page' field."
        ),
        "header total 2": "raised CurationError: World Bank response must be one complete page.",
        "header pages missing": (
            "raised CurationError: World Bank response has an invalid 'pages' field."
        ),
        "header page 1.0": "raised CurationError: World Bank response has an invalid 'page' field.",
        "header page '+1'": (
            "raised CurationError: World Bank response has an invalid 'page' field."
        ),
        "header page '\u0661'": (
            "raised CurationError: World Bank response has an invalid 'page' field."
        ),
        "header pages '01'": [
            {
                "indicator_id": "NY.GDP.MKTP.CN",
                "indicator": "Indicator NY.GDP.MKTP.CN",
                "country_id": "PT",
                "country": "Portugal",
                "countryiso3code": "PRT",
                "date": 2025,
                "value": 1.0,
                "unit": None,
                "obs_status": None,
                "decimal": 0,
            }
        ],
        "columns in another order": (
            "raised CurationError: World Bank columns must follow the adapter's fixed schema."
        ),
        "a column missing": (
            "raised CurationError: World Bank columns must follow the adapter's fixed schema."
        ),
    },
    "sdmx": {
        "the lab's labelled file": [
            {
                "STRUCTURE": "DATAFLOW",
                "REF_AREA": "PRT",
                "MEASURE": "EMP",
                "TIME_PERIOD": 2024,
                "OBS_VALUE": 76.5,
            },
            {
                "STRUCTURE": "DATAFLOW",
                "REF_AREA": "PRT",
                "MEASURE": "EMP",
                "TIME_PERIOD": 2025,
                "OBS_VALUE": 77.0,
            },
        ],
        "a code column not declared": (
            "raised CurationError: SDMX-CSV columns must be every code column, in file order."
        ),
        "code columns in another order": (
            "raised CurationError: SDMX-CSV columns must be every code column, in file order."
        ),
        "an empty file": "raised CurationError: Empty SDMX-CSV file.",
        "a header only": [],
        "a short row": "raised CurationError: SDMX-CSV row length differs from the header.",
        "a byte order mark": [
            {
                "STRUCTURE": "DATAFLOW",
                "REF_AREA": "PRT",
                "MEASURE": "EMP",
                "TIME_PERIOD": 2024,
                "OBS_VALUE": 76.5,
            },
            {
                "STRUCTURE": "DATAFLOW",
                "REF_AREA": "PRT",
                "MEASURE": "EMP",
                "TIME_PERIOD": 2025,
                "OBS_VALUE": 77.0,
            },
        ],
        "a quoted comma": [{"STRUCTURE": "DATA,FLOW", "TIME_PERIOD": 2024, "OBS_VALUE": 1}],
        "an empty value": [{"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": None}],
        "every digit of 2**53 + 1": [
            {"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": 9007199254740993}
        ],
        "a negative count": [{"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": -12}],
        "a count with a plus sign": [
            {"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": 7}
        ],
        "a lower-case code column": [
            {"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": 1}
        ],
        "count '1.5'": "raised CurationError: Adapted value does not match its declared type.",
        "count '2.0'": "raised CurationError: Adapted value does not match its declared type.",
        "count '1e3'": "raised CurationError: Adapted value does not match its declared type.",
        "count 'nan'": "raised CurationError: Adapted value does not match its declared type.",
        "count '0x10'": "raised CurationError: Adapted value does not match its declared type.",
        "count '1_000'": "raised CurationError: Adapted value does not match its declared type.",
        "count ' 1'": "raised CurationError: Adapted value does not match its declared type.",
        "count '\u0661'": "raised CurationError: Adapted value does not match its declared type.",
        "double 'inf'": "raised CurationError: Adapted value does not match its declared type.",
        "double '-inf'": "raised CurationError: Adapted value does not match its declared type.",
        "double 'nan'": "raised CurationError: Adapted value does not match its declared type.",
        "double '1e3'": [{"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": 1000.0}],
        "double '\u0661'": [{"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": 1.0}],
        "double '1_000'": [{"STRUCTURE": "DATAFLOW", "TIME_PERIOD": 2024, "OBS_VALUE": 1000.0}],
    },
    "typed": {
        "None": {
            "INTEGER": None,
            "BIGINT": None,
            "DOUBLE": None,
            "BOOLEAN": None,
            "VARCHAR": None,
            "DATE": None,
            "TIMESTAMP": None,
        },
        "empty text": {
            "INTEGER": None,
            "BIGINT": None,
            "DOUBLE": None,
            "BOOLEAN": None,
            "VARCHAR": None,
            "DATE": None,
            "TIMESTAMP": None,
        },
        "'0'": {
            "INTEGER": 0,
            "BIGINT": 0,
            "DOUBLE": 0.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "0",
            "DATE": "0",
            "TIMESTAMP": "0",
        },
        "'-12'": {
            "INTEGER": -12,
            "BIGINT": -12,
            "DOUBLE": -12.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "-12",
            "DATE": "-12",
            "TIMESTAMP": "-12",
        },
        "'+7'": {
            "INTEGER": 7,
            "BIGINT": 7,
            "DOUBLE": 7.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "+7",
            "DATE": "+7",
            "TIMESTAMP": "+7",
        },
        "'007'": {
            "INTEGER": 7,
            "BIGINT": 7,
            "DOUBLE": 7.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "007",
            "DATE": "007",
            "TIMESTAMP": "007",
        },
        "2**53 + 1 as text": {
            "INTEGER": 9007199254740993,
            "BIGINT": 9007199254740993,
            "DOUBLE": 9007199254740992.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "9007199254740993",
            "DATE": "9007199254740993",
            "TIMESTAMP": "9007199254740993",
        },
        "'1.5'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": 1.5,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "1.5",
            "DATE": "1.5",
            "TIMESTAMP": "1.5",
        },
        "'2.0'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": 2.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "2.0",
            "DATE": "2.0",
            "TIMESTAMP": "2.0",
        },
        "'1e3'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": 1000.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "1e3",
            "DATE": "1e3",
            "TIMESTAMP": "1e3",
        },
        "' 1'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": 1.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": " 1",
            "DATE": " 1",
            "TIMESTAMP": " 1",
        },
        "'inf'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "inf",
            "DATE": "inf",
            "TIMESTAMP": "inf",
        },
        "'nan'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "nan",
            "DATE": "nan",
            "TIMESTAMP": "nan",
        },
        "Arabic-Indic one": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": 1.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "\u0661",
            "DATE": "\u0661",
            "TIMESTAMP": "\u0661",
        },
        "'abc'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "abc",
            "DATE": "abc",
            "TIMESTAMP": "abc",
        },
        "'true'": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "true",
            "DATE": "true",
            "TIMESTAMP": "true",
        },
        "True": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": True,
            "VARCHAR": "True",
            "DATE": "True",
            "TIMESTAMP": "True",
        },
        "False": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": False,
            "VARCHAR": "False",
            "DATE": "False",
            "TIMESTAMP": "False",
        },
        "0": {
            "INTEGER": 0,
            "BIGINT": 0,
            "DOUBLE": 0.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "0",
            "DATE": "0",
            "TIMESTAMP": "0",
        },
        "3": {
            "INTEGER": 3,
            "BIGINT": 3,
            "DOUBLE": 3.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "3",
            "DATE": "3",
            "TIMESTAMP": "3",
        },
        "2**63": {
            "INTEGER": 9223372036854775808,
            "BIGINT": 9223372036854775808,
            "DOUBLE": 9.223372036854776e18,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "9223372036854775808",
            "DATE": "9223372036854775808",
            "TIMESTAMP": "9223372036854775808",
        },
        "2.0": {
            "INTEGER": 2,
            "BIGINT": 2,
            "DOUBLE": 2.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "2.0",
            "DATE": "2.0",
            "TIMESTAMP": "2.0",
        },
        "2.5": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": 2.5,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "2.5",
            "DATE": "2.5",
            "TIMESTAMP": "2.5",
        },
        "-0.0": {
            "INTEGER": 0,
            "BIGINT": 0,
            "DOUBLE": -0.0,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "-0.0",
            "DATE": "-0.0",
            "TIMESTAMP": "-0.0",
        },
        "infinity": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "inf",
            "DATE": "inf",
            "TIMESTAMP": "inf",
        },
        "nan": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "nan",
            "DATE": "nan",
            "TIMESTAMP": "nan",
        },
        "10**20": {
            "INTEGER": 100000000000000000000,
            "BIGINT": 100000000000000000000,
            "DOUBLE": 1e20,
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "100000000000000000000",
            "DATE": "100000000000000000000",
            "TIMESTAMP": "100000000000000000000",
        },
        "[1]": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "[1]",
            "DATE": "[1]",
            "TIMESTAMP": "[1]",
        },
        "{'a': 1}": {
            "INTEGER": "raised CurationError: Adapted value does not match its declared type.",
            "BIGINT": "raised CurationError: Adapted value does not match its declared type.",
            "DOUBLE": "raised CurationError: Adapted value does not match its declared type.",
            "BOOLEAN": "raised CurationError: Adapted value does not match its declared type.",
            "VARCHAR": "{'a': 1}",
            "DATE": "{'a': 1}",
            "TIMESTAMP": "{'a': 1}",
        },
    },
    "counts_and_positions": {
        "_header_count": {
            "1": 1,
            "'1'": 1,
            "'01'": 1,
            "''": "raised CurationError: World Bank response has an invalid 'page' field.",
            "'1.0'": "raised CurationError: World Bank response has an invalid 'page' field.",
            "True": "raised CurationError: World Bank response has an invalid 'page' field.",
            "None": "raised CurationError: World Bank response has an invalid 'page' field.",
            "-1": -1,
            "1.0": "raised CurationError: World Bank response has an invalid 'page' field.",
            "'\u0661'": "raised CurationError: World Bank response has an invalid 'page' field.",
            "'1 '": "raised CurationError: World Bank response has an invalid 'page' field.",
        },
        "_header_count, missing": (
            "raised CurationError: World Bank response has an invalid 'total' field."
        ),
        "_cube_positions": {
            "0 and 3 of 4": [0, 3],
            "4 of 4": "raised CurationError: JSON-stat cell outside the cube.",
            "'01'": "raised CurationError: JSON-stat cell key is not a canonical position.",
            "none": [],
            "'-0'": "raised CurationError: JSON-stat cell key is not a canonical position.",
            "'10' of 11": [10],
        },
    },
    "command": {
        "plan": {
            "calls": [],
            "exit": None,
            "stderr": "",
            "stdout": {
                "recipe_sha256": "0811eb32386b9b9bad354b231ff3b7d8f799de3b5d9b7dd2fe64768998f826b3",
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "tables": ["example.observations"],
                "writes": False,
            },
            "stdout is sorted JSON": True,
        },
        "plan, r2": {
            "calls": [],
            "exit": None,
            "stderr": "",
            "stdout": {
                "recipe_sha256": "0811eb32386b9b9bad354b231ff3b7d8f799de3b5d9b7dd2fe64768998f826b3",
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "tables": ["example.observations"],
                "writes": False,
            },
            "stdout is sorted JSON": True,
        },
        "plan, r2 with a location": {
            "calls": [],
            "exit": None,
            "stderr": "",
            "stdout": {
                "recipe_sha256": "0811eb32386b9b9bad354b231ff3b7d8f799de3b5d9b7dd2fe64768998f826b3",
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "tables": ["example.observations"],
                "writes": False,
            },
            "stdout is sorted JSON": True,
        },
        "plan with an output root": {
            "calls": [],
            "exit": None,
            "stderr": "",
            "stdout": {
                "recipe_sha256": "0811eb32386b9b9bad354b231ff3b7d8f799de3b5d9b7dd2fe64768998f826b3",
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "tables": ["example.observations"],
                "writes": False,
            },
            "stdout is sorted JSON": True,
        },
        "plan, another commit": {
            "calls": [],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "plan, a short commit": {
            "calls": [],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "plan, a source outside the inventory": {
            "calls": [],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "plan, a missing recipe": {
            "calls": [],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "no output root": {
            "calls": [],
            "exit": 2,
            "stderr": (
                "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST -"
                "-catalog CATALOG\n                                        --commit COMMIT [--"
                "output-root OUTPUT_ROOT] [--plan]\n                                        [--"
                "backend {offline,r2}] [--cache-root CACHE_ROOT]\n                                 "
                "       [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT]\ndata-platform-lab "
                "generic-curate: error: Select an output root for curation.\n"
            ),
            "stdout": "",
        },
        "a bucket without r2": {
            "calls": [],
            "exit": 2,
            "stderr": (
                "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST -"
                "-catalog CATALOG\n                                        --commit COMMIT [--"
                "output-root OUTPUT_ROOT] [--plan]\n                                        [--"
                "backend {offline,r2}] [--cache-root CACHE_ROOT]\n                                 "
                "       [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT]\ndata-platform-lab "
                "generic-curate: error: R2 location settings require --backend r2.\n"
            ),
            "stdout": "",
        },
        "an endpoint without r2": {
            "calls": [],
            "exit": 2,
            "stderr": (
                "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST -"
                "-catalog CATALOG\n                                        --commit COMMIT [--"
                "output-root OUTPUT_ROOT] [--plan]\n                                        [--"
                "backend {offline,r2}] [--cache-root CACHE_ROOT]\n                                 "
                "       [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT]\ndata-platform-lab "
                "generic-curate: error: R2 location settings require --backend r2.\n"
            ),
            "stdout": "",
        },
        "no recipe": {
            "calls": [],
            "exit": 2,
            "stderr": (
                "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST -"
                "-catalog CATALOG\n                                        --commit COMMIT [--"
                "output-root OUTPUT_ROOT] [--plan]\n                                        [--"
                "backend {offline,r2}] [--cache-root CACHE_ROOT]\n                                 "
                "       [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT]\ndata-platform-lab "
                "generic-curate: error: the following arguments are required: --recipe\n"
            ),
            "stdout": "",
        },
        "unknown argument": {
            "calls": [],
            "exit": 2,
            "stderr": (
                "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST -"
                "-catalog CATALOG\n                                        --commit COMMIT [--"
                "output-root OUTPUT_ROOT] [--plan]\n                                        [--"
                "backend {offline,r2}] [--cache-root CACHE_ROOT]\n                                 "
                "       [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT]\ndata-platform-lab "
                "generic-curate: error: unrecognized arguments: --verbose\n"
            ),
            "stdout": "",
        },
        "help": {
            "calls": [],
            "exit": 0,
            "stderr": "",
            "stdout": (
                "usage: data-platform-lab generic-curate [-h] --recipe RECIPE --manifest MANIFEST -"
                "-catalog CATALOG\n                                        --commit COMMIT [--"
                "output-root OUTPUT_ROOT] [--plan]\n                                        [--"
                "backend {offline,r2}] [--cache-root CACHE_ROOT]\n                                 "
                "       [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT]\n\noptions:\n  -h, --"
                "help            show this help message and exit\n  --recipe RECIPE\n  --manifest "
                "MANIFEST\n  --catalog CATALOG\n  --commit COMMIT\n  --output-root OUTPUT_ROOT\n  -"
                "-plan\n  --backend {offline,r2}\n  --cache-root CACHE_ROOT\n  --r2-bucket R2_"
                "BUCKET\n  --r2-endpoint R2_ENDPOINT\n"
            ),
        },
        "curate offline": {
            "calls": [],
            "exit": None,
            "stderr": "",
            "stdout": {
                "manifest": "manifests/<manifest>.json",
                "manifest_sha256": "<manifest>",
                "table_count": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.observations",
                        "format": "csv",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0",
                                "sha256": (
                                    "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c"
                                    "8a"
                                ),
                                "size_bytes": 20,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/1",
                                "sha256": (
                                    "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a922"
                                    "68"
                                ),
                                "size_bytes": 17,
                            },
                        ],
                    }
                ],
            },
            "stdout is the receipt as sorted JSON": True,
            "with DuckDB 2.0.1": (
                '{"manifest": "manifests/b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1a4cfd2b59f'
                '09c528.json", "manifest_sha256": "b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1'
                'a4cfd2b59f09c528", "table_count": 1, "tables": [{"artifact": "parquet/'
                '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet", '
                '"columns": [{"name": "year", "nullable": false, "type": "INTEGER"}, {"name": '
                '"value", "nullable": true, "type": "DOUBLE"}], "dataset_id": "example.'
                'observations", "format": "csv", "grain": ["year"], "layer": "silver", "model_'
                'version": 1, "parquet_sha256": "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbd'
                'f9389cd6974a95", "rows": 2, "size_bytes": 355, "sources": [{"dataset_id": '
                '"example", "path": "datasets/example/raw/0", "sha256": '
                '"c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a", "size_bytes": '
                '20}, {"dataset_id": "example", "path": "datasets/example/raw/1", "sha256": '
                '"9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268", "size_bytes": '
                "17}]}]}\n"
            ),
        },
        "curate offline again": {
            "calls": [],
            "exit": None,
            "stderr": "",
            "stdout": {
                "manifest": "manifests/<manifest>.json",
                "manifest_sha256": "<manifest>",
                "table_count": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.observations",
                        "format": "csv",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0",
                                "sha256": (
                                    "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c"
                                    "8a"
                                ),
                                "size_bytes": 20,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/1",
                                "sha256": (
                                    "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a922"
                                    "68"
                                ),
                                "size_bytes": 17,
                            },
                        ],
                    }
                ],
            },
            "stdout is the receipt as sorted JSON": True,
            "with DuckDB 2.0.1": (
                '{"manifest": "manifests/b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1a4cfd2b59f'
                '09c528.json", "manifest_sha256": "b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1'
                'a4cfd2b59f09c528", "table_count": 1, "tables": [{"artifact": "parquet/'
                '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet", '
                '"columns": [{"name": "year", "nullable": false, "type": "INTEGER"}, {"name": '
                '"value", "nullable": true, "type": "DOUBLE"}], "dataset_id": "example.'
                'observations", "format": "csv", "grain": ["year"], "layer": "silver", "model_'
                'version": 1, "parquet_sha256": "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbd'
                'f9389cd6974a95", "rows": 2, "size_bytes": 355, "sources": [{"dataset_id": '
                '"example", "path": "datasets/example/raw/0", "sha256": '
                '"c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a", "size_bytes": '
                '20}, {"dataset_id": "example", "path": "datasets/example/raw/1", "sha256": '
                '"9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268", "size_bytes": '
                "17}]}]}\n"
            ),
        },
        "curate offline, missing from the cache": {
            "calls": [],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "curate r2, missing from the cache": {
            "calls": [
                (
                    'open_registry_mirror[[null, null], ["DPL_MIRROR_ACCESS_KEY_ID", "DPL_MIRROR_'
                    'BUCKET", "DPL_MIRROR_ENDPOINT", "DPL_MIRROR_SECRET_ACCESS_KEY"], {"root": '
                    "null}]"
                ),
                (
                    "open_reader(sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de84604"
                    "75c8a)"
                ),
                (
                    "open_reader(sha256/9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a"
                    "92268)"
                ),
            ],
            "exit": None,
            "stderr": "",
            "stdout": {
                "manifest": "manifests/<manifest>.json",
                "manifest_sha256": "<manifest>",
                "table_count": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.observations",
                        "format": "csv",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0",
                                "sha256": (
                                    "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c"
                                    "8a"
                                ),
                                "size_bytes": 20,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/1",
                                "sha256": (
                                    "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a922"
                                    "68"
                                ),
                                "size_bytes": 17,
                            },
                        ],
                    }
                ],
            },
            "stdout is the receipt as sorted JSON": True,
            "with DuckDB 2.0.1": (
                '{"manifest": "manifests/b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1a4cfd2b59f'
                '09c528.json", "manifest_sha256": "b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1'
                'a4cfd2b59f09c528", "table_count": 1, "tables": [{"artifact": "parquet/'
                '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet", '
                '"columns": [{"name": "year", "nullable": false, "type": "INTEGER"}, {"name": '
                '"value", "nullable": true, "type": "DOUBLE"}], "dataset_id": "example.'
                'observations", "format": "csv", "grain": ["year"], "layer": "silver", "model_'
                'version": 1, "parquet_sha256": "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbd'
                'f9389cd6974a95", "rows": 2, "size_bytes": 355, "sources": [{"dataset_id": '
                '"example", "path": "datasets/example/raw/0", "sha256": '
                '"c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a", "size_bytes": '
                '20}, {"dataset_id": "example", "path": "datasets/example/raw/1", "sha256": '
                '"9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268", "size_bytes": '
                "17}]}]}\n"
            ),
        },
        "curate r2 again, now cached": {
            "calls": [],
            "exit": None,
            "stderr": "",
            "stdout": {
                "manifest": "manifests/<manifest>.json",
                "manifest_sha256": "<manifest>",
                "table_count": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.observations",
                        "format": "csv",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0",
                                "sha256": (
                                    "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c"
                                    "8a"
                                ),
                                "size_bytes": 20,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/1",
                                "sha256": (
                                    "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a922"
                                    "68"
                                ),
                                "size_bytes": 17,
                            },
                        ],
                    }
                ],
            },
            "stdout is the receipt as sorted JSON": True,
            "with DuckDB 2.0.1": (
                '{"manifest": "manifests/b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1a4cfd2b59f'
                '09c528.json", "manifest_sha256": "b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1'
                'a4cfd2b59f09c528", "table_count": 1, "tables": [{"artifact": "parquet/'
                '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet", '
                '"columns": [{"name": "year", "nullable": false, "type": "INTEGER"}, {"name": '
                '"value", "nullable": true, "type": "DOUBLE"}], "dataset_id": "example.'
                'observations", "format": "csv", "grain": ["year"], "layer": "silver", "model_'
                'version": 1, "parquet_sha256": "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbd'
                'f9389cd6974a95", "rows": 2, "size_bytes": 355, "sources": [{"dataset_id": '
                '"example", "path": "datasets/example/raw/0", "sha256": '
                '"c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a", "size_bytes": '
                '20}, {"dataset_id": "example", "path": "datasets/example/raw/1", "sha256": '
                '"9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268", "size_bytes": '
                "17}]}]}\n"
            ),
        },
        "curate r2 with a location": {
            "calls": [
                (
                    'open_registry_mirror[["example-other", "https://example.invalid"], [], '
                    '{"root": null}]'
                ),
                (
                    "open_reader(sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de84604"
                    "75c8a)"
                ),
                (
                    "open_reader(sha256/9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a"
                    "92268)"
                ),
            ],
            "exit": None,
            "stderr": "",
            "stdout": {
                "manifest": "manifests/<manifest>.json",
                "manifest_sha256": "<manifest>",
                "table_count": 1,
                "tables": [
                    {
                        "artifact": "parquet/<parquet 0>.parquet",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER"},
                            {"name": "value", "nullable": True, "type": "DOUBLE"},
                        ],
                        "dataset_id": "example.observations",
                        "format": "csv",
                        "grain": ["year"],
                        "layer": "silver",
                        "model_version": 1,
                        "parquet_sha256": "<parquet 0>",
                        "rows": 2,
                        "size_bytes": "<size of parquet 0>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/0",
                                "sha256": (
                                    "c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c"
                                    "8a"
                                ),
                                "size_bytes": 20,
                            },
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/1",
                                "sha256": (
                                    "9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a922"
                                    "68"
                                ),
                                "size_bytes": 17,
                            },
                        ],
                    }
                ],
            },
            "stdout is the receipt as sorted JSON": True,
            "with DuckDB 2.0.1": (
                '{"manifest": "manifests/b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1a4cfd2b59f'
                '09c528.json", "manifest_sha256": "b3ffe00f1ae90454433f5e6a126e6726d86c2b731116cbe1'
                'a4cfd2b59f09c528", "table_count": 1, "tables": [{"artifact": "parquet/'
                '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet", '
                '"columns": [{"name": "year", "nullable": false, "type": "INTEGER"}, {"name": '
                '"value", "nullable": true, "type": "DOUBLE"}], "dataset_id": "example.'
                'observations", "format": "csv", "grain": ["year"], "layer": "silver", "model_'
                'version": 1, "parquet_sha256": "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbd'
                'f9389cd6974a95", "rows": 2, "size_bytes": 355, "sources": [{"dataset_id": '
                '"example", "path": "datasets/example/raw/0", "sha256": '
                '"c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a", "size_bytes": '
                '20}, {"dataset_id": "example", "path": "datasets/example/raw/1", "sha256": '
                '"9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268", "size_bytes": '
                "17}]}]}\n"
            ),
        },
        "curate r2, the mirror fails": {
            "calls": [
                (
                    'open_registry_mirror[[null, null], ["DPL_MIRROR_ACCESS_KEY_ID", "DPL_MIRROR_'
                    'BUCKET", "DPL_MIRROR_ENDPOINT", "DPL_MIRROR_SECRET_ACCESS_KEY"], {"root": '
                    "null}]"
                )
            ],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "curate, the output overlaps the cache": {
            "calls": [],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "default cache root": {
            "calls": [
                "RawResolver(<home>/.cache/dpl/raw, mirror_factory=None)",
                "resolve(sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a)",
            ],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "default cache root, r2": {
            "calls": [
                "RawResolver(<home>/.cache/dpl/raw, mirror_factory=a factory)",
                "resolve(sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a)",
            ],
            "exit": 1,
            "stderr": "Curation failed; check recipe, input integrity, schema and output root.\n",
            "stdout": "",
        },
        "curate r2 without mirror settings": {
            "calls": [],
            "exit": 2,
            "stderr": (
                "Object storage role raw-mirror-read is not usable.; missing: DPL_MIRROR_BUCKET, "
                "DPL_MIRROR_ENDPOINT, DPL_MIRROR_ACCESS_KEY_ID, DPL_MIRROR_SECRET_ACCESS_KEY\n"
            ),
            "stdout": "",
        },
        "run as a script": {
            "exit": 0,
            "stdout": {
                "recipe_sha256": "0811eb32386b9b9bad354b231ff3b7d8f799de3b5d9b7dd2fe64768998f826b3",
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "tables": ["example.observations"],
                "writes": False,
            },
            "stderr": "",
        },
        "files": {
            "silver": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "silver-r2": ["manifests/<manifest>.json", "parquet/<parquet 0>.parquet"],
            "empty": [
                "sha256/9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268",
                "sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a",
            ],
            "cache-3": [
                "sha256/9731ea5c3198aafdac7f528d786d43dcf03cfc7972163ba4b678e82338a92268",
                "sha256/c83cf7a2b0d524685c59b66df806dbe27fdb19bdaccb70a3db28de8460475c8a",
            ],
        },
    },
}

SUBJECT = SimpleNamespace(
    generic=generic,
    cli=cli,
    inventory=inventory,
    mirror=mirror,
    canonical_sha256=canonical_sha256,
    fixtures=FIXTURES,
    pilot=REPOSITORY / "configs" / "generic-silver-pilot.json",
    path=Path(data_platform_lakehouse.__file__ or "").resolve().parents[1],
)
SCENARIOS = scenarios()
NEEDS_DUCKDB = frozenset(
    {"formats", "batch", "quality", "resolution", "existing_outputs", "command"}
)
"""The groups that curate, and so run DuckDB."""


def _duckdb_version() -> str | None:
    try:
        return str(import_module("duckdb").__version__)
    except ModuleNotFoundError:
        return None


def _without_parquet(value: Any) -> Any:
    """``value`` without the results under ``PARQUET``, which depend on the DuckDB version."""
    if isinstance(value, dict):
        return {key: _without_parquet(item) for key, item in value.items() if key != PARQUET}
    if isinstance(value, list):
        return [_without_parquet(item) for item in value]
    return value


def _same(observed: Any, expected: Any) -> None:
    assert observed == expected
    # Dictionary equality ignores order; receipt keys and listings must also keep it.
    assert json.dumps(observed, ensure_ascii=False) == json.dumps(expected, ensure_ascii=False)


@pytest.fixture(scope="module")
def observed(tmp_path_factory: pytest.TempPathFactory) -> Callable[[str], Any]:
    """Each scenario group's results, computed once for both comparisons."""
    results: dict[str, Any] = {}

    def run(group: str) -> Any:
        if group in NEEDS_DUCKDB:
            pytest.importorskip("duckdb")
        if group not in results:
            results[group] = _plain(SCENARIOS[group](SUBJECT, tmp_path_factory.mktemp(group)))
        return results[group]

    return run


@pytest.mark.parametrize("group", list(FROZEN))
def test_outcomes_are_frozen(group: str, observed: Callable[[str], Any]) -> None:
    _same(_without_parquet(observed(group)), _without_parquet(FROZEN[group]))


@pytest.mark.skipif(
    _duckdb_version() != "2.0.1",
    reason="Parquet bytes depend on the DuckDB version; they were frozen with DuckDB 2.0.1",
)
@pytest.mark.parametrize(
    "group", [group for group in FROZEN if _without_parquet(FROZEN[group]) != FROZEN[group]]
)
def test_parquet_digests_and_manifests_are_frozen_under_duckdb_2_0_1(
    group: str, observed: Callable[[str], Any]
) -> None:
    _same(observed(group), FROZEN[group])


def test_every_scenario_group_is_frozen() -> None:
    assert list(SCENARIOS) == list(FROZEN)


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = REPOSITORY / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
