"""Byte-equality of the partitioned v3 research archive and its command with data-platform-lab.

A partitioned catalogue (``catalog/v3/<sha256>.json``) holds a generic Silver batch's v2 manifest
and, for every table, one integer partition column and the ordered inventory of its bounded
Parquet shards, identified by the SHA-256 of that inventory (``_set_hash``). The manifest's
canonical bytes and their SHA-256 (the catalogue's identity), the partition-set identities, the
object keys, the shard boundaries, the validation of every field and its messages, the
``describe()`` and ``PartitionCatalog.load`` reports, the objects publication writes and the
partitioned-data command's JSON output, exit statuses and messages must not change when the lab
starts importing these modules from here: published catalogues and their readers depend on them.
Every expected value below was computed by running the scenario code in this file against the
lab's own modules at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``, with
DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which
agreed, and frozen here.

Publication, discovery and loads check shard bytes by their SHA-256 and size and never read
Parquet, so most groups publish stand-in shard files and their values do not depend on DuckDB.
The ``staged`` group splits Silver tables with DuckDB: the shard boundaries, the SQL and the
staging files are compared with any version, and everything that depends on the bytes DuckDB
writes (digests, sizes, identities and the output that records them) is kept under its
``PARQUET`` key and compared only under DuckDB 2.0.1, the version of the lock and of the lab. All
inputs are neutral examples, the storage settings are fake values and no settings file is read.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import sys
import tempfile
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from dataclasses import fields
from functools import partial
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_lakehouse.archive import (
    catalogue,
    cli,
    generic,
    partitioned,
    partitioned_cli,
    registry,
)
from data_platform_lakehouse.curation import generic as curation
from data_platform_lakehouse.raw import inventory, mirror

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
REPOSITORY = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"


# Scenario code. It was run against the lab's research/partitioned.py and
# research/partitioned_cli.py, with the lab's research/generic_archive.py, research/cli.py,
# research/catalog.py, research/registry.py, research/inventory.py, research/raw.py,
# curation/generic.py and storage package, at SOURCE_COMMIT to compute FROZEN, and the tests
# below run it, unchanged, against this package's modules. ``subject`` names the modules under
# test, the local store and the fixture directory; ``work`` is an empty directory. Paths are shown
# by labels (<work>, <archive>, <cache>, ...). Every command runs with an explicit environment,
# and the archive command with an empty table of registered operations and ``sys.argv[0]`` set to
# PROGRAM; storage selection is recorded by stand-ins that call the real code.

COMMIT = "0123456789abcdef" * 2 + "01234567"
"""A registry commit: 40 lowercase hexadecimal digits."""
PARQUET = "with DuckDB 2.0.1"
"""The key of the results that depend on the bytes DuckDB writes: Parquet and what hashes it."""
COMMAND_ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0"}
"""argparse wraps its usage to the terminal's width, and Python 3.14 colours it on terminals."""
PROGRAM = "research-data"
DATASET = "example.observations"
COPY = "example.copy"
SOURCE = "datasets/example/raw/observations.csv"
RAW = b"year,value\n2020,1.5\n2021,\n"
"""The pinned source file of the batch; the archive checks its SHA-256 and size, never its bytes."""
ENGINE = "v2.0.1"
RECEIPT_FIELDS = (
    "schema_version",
    "family",
    "registry",
    "inventory_sha256",
    "catalog_sha256",
    "recipe_sha256",
    "engine_version",
    "tables",
)
SHARDS = ((2020, 0, b"example shard: 2020, part 0\n"), (2021, 0, b"example shard: 2021, part 0\n"))
"""Stand-in shard objects: publication and loads check their SHA-256 and size, never read them."""
DEPENDENT = frozenset(
    {
        "catalog_sha256",
        "partition_set_sha256",
        "sha256",
        "size_bytes",
        "selected_bytes",
        "path",
        "vintage_sha256",
        "source_parquet_sha256",
        "parquet_sha256",
        "artifact",
    }
)
"""Report keys whose values hash or measure Parquet bytes that DuckDB writes."""
_ENDPOINT = f"https://{'0123456789abcdef' * 2}.r2.cloudflarestorage.com"
PUBLISHER = {
    "DPL_CURATED_BUCKET": "example-bucket",
    "DPL_CURATED_ENDPOINT": _ENDPOINT,
    "DPL_CURATED_ACCESS_KEY_ID": "a" * 32,
    "DPL_CURATED_SECRET_ACCESS_KEY": "b" * 64,
}
"""Shaped like the curated archive's publisher settings, as the role requires; none is real."""
READER = {
    "DPL_CURATED_BUCKET": "example-bucket",
    "DPL_CURATED_ENDPOINT": _ENDPOINT,
    "DPL_CURATED_READ_ACCESS_KEY_ID": "c" * 32,
    "DPL_CURATED_READ_SECRET_ACCESS_KEY": "d" * 64,
}
"""Shaped like the curated archive's reader settings; none is real."""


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


def _compact(value: Any) -> bytes:
    """Sorted compact JSON and a newline: the curation receipt's encoding."""
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def _canonical(value: Any) -> bytes:
    """The catalogue's canonical encoding: sorted compact UTF-8 JSON and a newline."""
    text = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    return (text + "\n").encode("utf-8")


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
    """Shows paths and digests by labels, longest first.

    A path is recognised as given and resolved, with either separator, and escaped as in JSON
    text; the rest of a labelled path is then shown with ``/`` separators.
    """

    def __init__(self) -> None:
        self.names: dict[str, str] = {}
        self.paths: set[str] = set()

    def path(self, path: Path, label: str) -> None:
        for form in (path, path.resolve()):
            for text in (str(form), form.as_posix()):
                for name in (text, json.dumps(text)[1:-1]):
                    self.names.setdefault(name, label)
                    self.paths.add(name)

    def add(self, value: str, label: str) -> None:
        self.names.setdefault(value, label)

    def shown(self, value: Any) -> Any:
        if isinstance(value, str):
            separators = False
            for name in sorted(self.names, key=len, reverse=True):
                if name in value:
                    value = value.replace(name, self.names[name])
                    separators = separators or name in self.paths
            return value.replace("\\\\", "/").replace("\\", "/") if separators else value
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


def _columns(kind: str = "INTEGER") -> list[dict[str, Any]]:
    return [
        {"name": "year", "type": kind, "nullable": False},
        {"name": "value", "type": "DOUBLE", "nullable": True},
    ]


def _registry_catalogue(**licence: Any) -> dict[str, Any]:
    """The registry catalogue of the lab's ``_batch`` test fixture."""
    return {
        "schema_version": 1,
        "datasets": [
            {
                "id": "example",
                "path": "datasets/example",
                "title": "Example annual observations",
                "description": "Reviewed source values",
                "snapshot": "2021",
                "source": {"publisher": "Example publisher", "url": "https://example.org/source"},
                "license": {
                    "name": "CC BY 4.0",
                    "url": "https://creativecommons.org/licenses/by/4.0/",
                    "redistribution": "allowed",
                    **licence,
                },
            }
        ],
    }


def _inventory_manifest(files: list[tuple[str, bytes]]) -> bytes:
    """A mirror inventory of ``(path, payload)`` files at COMMIT."""
    return _canonical(
        {
            "commit": COMMIT,
            "key_format": "sha256/<sha256 of the file bytes>",
            "files": [
                {
                    "dataset_id": path.split("/")[1],
                    "path": path,
                    "sha256": _sha(payload),
                    "bytes": len(payload),
                    "key": f"sha256/{_sha(payload)}",
                }
                for path, payload in files
            ],
        }
    )


def _batch(
    subject: Any,
    work: Path,
    *,
    parquet: bytes | None = None,
    columns: list[dict[str, Any]] | None = None,
    grain: tuple[str, ...] = ("year",),
    rows: int = 2,
) -> dict[str, Any]:
    """A generic curation output and its trusted inputs, as curation writes them.

    The table is ``tests/fixtures/curation/observations.parquet`` (``year`` INTEGER, ``value``
    DOUBLE; 2020 1.5 and 2021 NULL), or ``parquet`` with ``columns``, ``grain`` and ``rows``,
    written under its SHA-256; the receipt is the one curation writes for it, with the engine
    version DuckDB 2.0.1 reports.
    """
    work.mkdir(parents=True, exist_ok=True)
    root = work / "silver"
    if parquet is None:
        parquet = (subject.fixtures / "curation" / "observations.parquet").read_bytes()
    digest = _sha(parquet)
    (root / "parquet").mkdir(parents=True)
    (root / "parquet" / f"{digest}.parquet").write_bytes(parquet)
    inventory_path = work / "inventory.json"
    inventory_path.write_bytes(_inventory_manifest([(SOURCE, RAW)]))
    catalogue_path = work / "catalog.json"
    catalogue_path.write_bytes(_canonical(_registry_catalogue()))
    model = {
        "dataset_id": DATASET,
        "sources": [SOURCE],
        "format": "csv",
        "columns": columns or _columns(),
        "grain": list(grain),
    }
    recipe_path = work / "recipe.json"
    recipe_path.write_bytes(json.dumps({"schema_version": 1, "tables": [model]}).encode())
    value: dict[str, Any] = {
        "schema_version": 1,
        "family": "generic-silver",
        "registry": {"repository": "DiogoRibeiro7/data", "commit": COMMIT},
        "inventory_sha256": _sha(inventory_path.read_bytes()),
        "catalog_sha256": _sha(catalogue_path.read_bytes()),
        "recipe_sha256": _sha(recipe_path.read_bytes()),
        "engine_version": ENGINE,
        "tables": [
            {
                "dataset_id": DATASET,
                "layer": "silver",
                "model_version": 1,
                "format": "csv",
                "columns": columns or _columns(),
                "grain": list(grain),
                "rows": rows,
                "sources": [
                    {
                        "dataset_id": "example",
                        "path": SOURCE,
                        "sha256": _sha(RAW),
                        "size_bytes": len(RAW),
                    }
                ],
                "parquet_sha256": digest,
                "size_bytes": len(parquet),
                "artifact": f"parquet/{digest}.parquet",
            }
        ],
    }
    raw = _compact(value)
    (root / "manifests").mkdir()
    (root / "manifests" / f"{_sha(raw)}.json").write_bytes(raw)
    return {
        "root": root,
        "identity": _sha(raw),
        "recipe": recipe_path,
        "inventory": inventory_path,
        "catalog": catalogue_path,
        "parquet": digest,
    }


def _selection(batch: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """The keyword arguments of ``prepare_generic_manifest``."""
    return {
        "root": batch["root"],
        "manifest_sha256": batch["identity"],
        "recipe": batch["recipe"],
        "inventory_manifest": batch["inventory"],
        "registry_catalog": batch["catalog"],
        "registry_commit": COMMIT,
        **changes,
    }


def _arguments(batch: dict[str, Any]) -> list[str]:
    """The commands' arguments that select ``batch``."""
    return [
        "--work-root",
        str(batch["root"]),
        "--curation-manifest-sha256",
        batch["identity"],
        "--recipe",
        str(batch["recipe"]),
        "--inventory-manifest",
        str(batch["inventory"]),
        "--registry-catalog",
        str(batch["catalog"]),
        "--registry-commit",
        COMMIT,
    ]


def _rebound(value: dict[str, Any]) -> dict[str, Any]:
    """``value`` with ``vintage_sha256`` bound again to its receipt fields."""
    receipt = {key: value[key] for key in RECEIPT_FIELDS if key in value}
    return {**value, "vintage_sha256": _sha(_compact({**receipt, "schema_version": 1}))}


def _curation(subject: Any, work: Path, *, second: bool = False) -> dict[str, Any]:
    """The v2 manifest of the fixture batch; with ``second``, also a copy of its table."""
    batch = _batch(subject, work)
    curation: dict[str, Any] = subject.generic.prepare_generic_manifest(**_selection(batch))[0]
    if second:
        curation["tables"].append(
            {**json.loads(json.dumps(curation["tables"][0])), "dataset_id": COPY}
        )
        curation = _rebound(curation)
    return curation


def _shard_files(
    work: Path, shards: tuple[tuple[int, int, bytes], ...] = SHARDS
) -> tuple[list[dict[str, Any]], dict[str, Path]]:
    """Stand-in shard files of one row each, and their inventory."""
    work.mkdir(parents=True, exist_ok=True)
    items: list[dict[str, Any]] = []
    paths: dict[str, Path] = {}
    for value, part, payload in shards:
        path = work / f"{value}-{part}.bin"
        path.write_bytes(payload)
        items.append(
            {
                "value": value,
                "part": part,
                "rows": 1,
                "sha256": _sha(payload),
                "size_bytes": len(payload),
            }
        )
        paths[_sha(payload)] = path
    return items, paths


def _set_identity(column: Any, shards: Any) -> str:
    """A partition set's identity: the SHA-256 of its column and ordered shard inventory."""
    return _sha(_canonical({"column": column, "shards": shards}))


def _partition(dataset: str, shards: list[dict[str, Any]], column: str = "year") -> dict[str, Any]:
    return {
        "dataset_id": dataset,
        "column": column,
        "partition_set_sha256": _set_identity(column, shards),
        "shards": json.loads(json.dumps(shards)),
    }


def _v3(curation: dict[str, Any], *tables: dict[str, Any]) -> dict[str, Any]:
    return {
        "schema_version": 3,
        "family": "partitioned-silver",
        "curation": curation,
        "tables": list(tables),
    }


def _shape(value: Any) -> Any:
    """``value`` without what depends on the Parquet bytes DuckDB writes."""
    if isinstance(value, dict):
        return {
            key: f"<{key}>" if key in DEPENDENT else _shape(item) for key, item in value.items()
        }
    if isinstance(value, list):
        return [_shape(item) for item in value]
    return value


def _kind(function: Callable[[], Any]) -> str:
    """The type of what ``function`` raised, or that it returned."""
    try:
        function()
    except Exception as error:
        return f"raised {type(error).__name__}"
    return "returned"


def _boundaries(shards: Any) -> list[list[int]]:
    return [[shard["value"], shard["part"], shard["rows"]] for shard in shards]


class _Store:
    """Records how a command opens storage: ``_store`` calls and resolved storage roles."""

    def __init__(self, subject: Any, labels: _Labels, remote: Path) -> None:
        self.subject = subject
        self.labels = labels
        self.remote = remote
        self.calls: list[Any] = []
        self.store = subject.cli._store
        self.resolve = subject.cli.resolve_object_store

    def open(self, args: Any, settings: Any, **options: Any) -> Any:
        self.calls.append(
            {
                "backend": args.backend,
                "archive_root": None if args.archive_root is None else str(args.archive_root),
                "settings": sorted(settings),
                **{key: value for key, value in options.items() if key != "root"},
                "root": options.get("root"),
            }
        )
        return self.store(args, settings, **options)

    def resolved(self, role: Any, **options: Any) -> Any:
        settings = self.resolve(role, **options)
        self.calls.append(
            {
                "role": role.value,
                **{key: value for key, value in options.items() if key != "environ"},
                "root": options.get("root"),
                "describe": settings.describe(),
            }
        )
        remote = self.subject.LocalBlobStore(self.remote)
        return SimpleNamespace(open=lambda: remote)


def _command(main: Callable[..., None], arguments: list[str], **options: Any) -> dict[str, Any]:
    """Run a command in this process: its exit status, output and messages."""
    stdout, stderr = io.StringIO(), io.StringIO()
    status: object = 0
    module = sys.modules["__main__"]
    saved = (sys.argv[0], getattr(module, "__spec__", None))
    sys.argv[0] = PROGRAM
    module.__spec__ = None
    try:
        with _environment(COMMAND_ENVIRONMENT), redirect_stdout(stdout), redirect_stderr(stderr):
            main(arguments, environ=options.get("environ", {}))
    except SystemExit as exit:
        status = exit.code
    finally:
        sys.argv[0], module.__spec__ = saved
    return {"exit": status, "stdout": stdout.getvalue(), "stderr": stderr.getvalue()}


@contextmanager
def _operations(subject: Any) -> Iterator[None]:
    """No registered operations and no loaders: the archive command's built-in operations only."""
    point = type(subject.registry.COMMANDS)("research-data operations")
    with (
        _swapped(subject.registry, COMMANDS=point),
        _swapped(subject.cli, _REPORTS={}, _ARCHIVE_SOURCES={}, _CATALOG_QUERIES={}),
    ):
        yield


def constants(subject: Any, work: Path) -> dict[str, Any]:
    """The constants, shard and partition-set identities, keys, checks and defaults."""
    partitioned = subject.partitioned
    shard = partitioned.Shard
    shards: tuple[Any, ...] = (shard(2020, 0, 1, "a" * 64, 10), shard(2020, 1, 2, "b" * 64, 20))
    shards += (shard(2021, 0, 1, "c" * 64, 30),)
    objects: tuple[Any, ...] = ({}, {"a": 1}, [], None)
    items: tuple[Any, ...] = ([{}], [], {}, [1], None)
    return {
        "prefix": partitioned.PARTITION_PREFIX,
        "max_shards": partitioned.MAX_SHARDS,
        "max_source_bytes": partitioned.MAX_SOURCE_BYTES,
        "default_rows": partitioned.DEFAULT_ROWS,
        "shard fields": [field.name for field in fields(shard)],
        "shard": shards[1].describe(),
        "set hashes": {
            "three shards": partitioned._set_hash("year", shards),
            "one shard": partitioned._set_hash("year", shards[:1]),
            "another column": partitioned._set_hash("period", shards),
            "no shards": partitioned._set_hash("year", ()),
        },
        "a set hash is the SHA-256 of its canonical inventory": partitioned._set_hash(
            "year", shards
        )
        == _set_identity("year", [item.describe() for item in shards]),
        "manifest keys": [
            _outcome(partial(partitioned._manifest_key, identity))
            for identity in ("0" * 64, "e" * 64, "E" * 64, "e" * 63, "latest")
        ],
        "integers": [
            _outcome(partial(partitioned._integer, value, 0, 10))
            for value in (0, 10, 11, -1, True, 1.0, "1", None)
        ],
        "objects": [_outcome(partial(partitioned._object, value)) for value in objects],
        "items": [_outcome(partial(partitioned._items, value)) for value in items],
        "defaults": {
            "prepare_partitioned": partitioned.prepare_partitioned.__kwdefaults__,
            "load": partitioned.PartitionCatalog.load.__kwdefaults__,
            "main": subject.partitioned_cli.main.__kwdefaults__,
        },
        "command description": subject.partitioned_cli.__doc__,
        "the command opens storage as the archive command does": subject.partitioned_cli._store
        is subject.cli._store,
    }


def _shard(value: dict[str, Any], index: int = 0) -> dict[str, Any]:
    shard: dict[str, Any] = value["tables"][0]["shards"][index]
    return shard


def _partitioned_table(value: dict[str, Any]) -> dict[str, Any]:
    table: dict[str, Any] = value["tables"][0]
    return table


def _rebind_sets(value: dict[str, Any]) -> None:
    """Bind every partition set's identity again to its column and shards."""
    for table in value["tables"]:
        table["partition_set_sha256"] = _set_identity(table["column"], table["shards"])


VARIANTS: list[tuple[str, bool, Callable[[dict[str, Any]], Any]]] = [
    ("unchanged", False, lambda value: None),
    ("no family", False, lambda value: value.pop("family")),
    ("an extra key", False, lambda value: value.update(notes="x")),
    ("schema version 2", False, lambda value: value.update(schema_version=2)),
    ("schema version True", False, lambda value: value.update(schema_version=True)),
    ("schema version 3.0", False, lambda value: value.update(schema_version=3.0)),
    ("another family", False, lambda value: value.update(family="generic-silver")),
    ("curation not an object", False, lambda value: value.update(curation=[])),
    ("curation unbound", False, lambda value: value["curation"].update(vintage_sha256="0" * 64)),
    ("curation schema version 1", False, lambda value: value["curation"].update(schema_version=1)),
    ("tables empty", False, lambda value: value.update(tables=[])),
    ("tables an object", False, lambda value: value.update(tables={})),
    ("a table not an object", False, lambda value: value.update(tables=["x"])),
    ("a table key missing", False, lambda value: _partitioned_table(value).pop("column")),
    ("a table key added", False, lambda value: _partitioned_table(value).update(notes="x")),
    (
        "an unknown dataset",
        False,
        lambda value: _partitioned_table(value).update(dataset_id="example.other"),
    ),
    ("a dataset ID not text", False, lambda value: _partitioned_table(value).update(dataset_id=1)),
    ("a column not text", False, lambda value: _partitioned_table(value).update(column=1)),
    ("a duplicated table", False, lambda value: value["tables"].append(value["tables"][0])),
    ("a nullable column", True, lambda value: _partitioned_table(value).update(column="value")),
    ("an absent column", True, lambda value: _partitioned_table(value).update(column="missing")),
    ("shards empty", True, lambda value: _partitioned_table(value).update(shards=[])),
    ("shards an object", False, lambda value: _partitioned_table(value).update(shards={})),
    ("a shard key missing", True, lambda value: _shard(value).pop("size_bytes")),
    ("a shard key added", True, lambda value: _shard(value).update(notes="x")),
    ("a value True", True, lambda value: _shard(value).update(value=True)),
    ("a value as text", True, lambda value: _shard(value).update(value="2020")),
    ("a value of 2**63", True, lambda value: _shard(value).update(value=2**63)),
    ("a value of -2**63", True, lambda value: _shard(value).update(value=-(2**63))),
    ("part 1 first", True, lambda value: _shard(value).update(part=1)),
    ("part 1024", True, lambda value: _shard(value).update(part=1024)),
    ("a second part", True, lambda value: _shard(value, 1).update(value=2020, part=1)),
    ("a part skipped", True, lambda value: _shard(value, 1).update(value=2020, part=2)),
    ("rows 0", True, lambda value: _shard(value).update(rows=0)),
    ("rows over the table's", True, lambda value: _shard(value).update(rows=3)),
    ("rows that differ in total", True, lambda value: _shard(value).update(rows=2)),
    (
        "an uppercase digest",
        True,
        lambda value: _shard(value).update(sha256=_shard(value)["sha256"].upper()),
    ),
    (
        "a short digest",
        True,
        lambda value: _shard(value).update(sha256=_shard(value)["sha256"][1:]),
    ),
    ("size 0", True, lambda value: _shard(value).update(size_bytes=0)),
    (
        "a size over the artifact budget",
        True,
        lambda value: _shard(value).update(size_bytes=64 * 1024 * 1024 + 1),
    ),
    (
        "a duplicated digest",
        True,
        lambda value: _shard(value, 1).update(sha256=_shard(value)["sha256"]),
    ),
    ("values out of order", True, lambda value: _partitioned_table(value)["shards"].reverse()),
    (
        "another set identity",
        False,
        lambda value: _partitioned_table(value).update(partition_set_sha256="f" * 64),
    ),
    (
        "an uppercase set identity",
        False,
        lambda value: _partitioned_table(value).update(
            partition_set_sha256=_partitioned_table(value)["partition_set_sha256"].upper()
        ),
    ),
    (
        "the set identity of another column",
        False,
        lambda value: _partitioned_table(value).update(
            partition_set_sha256=_set_identity("value", _partitioned_table(value)["shards"])
        ),
    ),
]


def _parsed(subject: Any, raw: bytes, identity: str) -> list[Any]:
    return [
        [
            entry.source.definition.dataset_id,
            entry.partition_column,
            entry.partition_set_sha256,
            [shard.describe() for shard in entry.shards],
        ]
        for entry in subject.partitioned.parse_partitioned(raw, identity)
    ]


def _parse(subject: Any, value: dict[str, Any]) -> Any:
    raw = _canonical(value)
    return _outcome(partial(_parsed, subject, raw, _sha(raw)))


def manifests(subject: Any, work: Path) -> dict[str, Any]:
    """A partitioned catalogue: its bytes, identity, key, entries and every refusal."""
    partitioned = subject.partitioned
    curation = _curation(subject, work / "one")
    shards, _ = _shard_files(work / "shards")
    manifest = _v3(curation, _partition(DATASET, shards))
    raw = subject.catalogue.canonical(manifest)
    identity = _sha(raw)
    entries = partitioned.parse_partitioned(raw, identity)
    variants: dict[str, Any] = {}
    for name, rebind, change in VARIANTS:
        value = json.loads(json.dumps(manifest))
        change(value)
        if rebind:
            _rebind_sets(value)
        variants[name] = _parse(subject, value)
    indented = json.dumps(manifest, indent=1).encode()
    variants["indented"] = _outcome(partial(_parsed, subject, indented, _sha(indented)))
    variants["another identity"] = _outcome(partial(_parsed, subject, raw, "e" * 64))
    variants["an uppercase identity"] = _outcome(partial(_parsed, subject, raw, identity.upper()))
    with _swapped(partitioned, MAX_MANIFEST=len(raw)):
        variants["a byte budget of its size"] = _outcome(partial(_parsed, subject, raw, identity))
    with _swapped(partitioned, MAX_MANIFEST=len(raw) - 1):
        variants["a byte budget below its size"] = _outcome(
            partial(_parsed, subject, raw, identity)
        )
    with _swapped(partitioned, MAX_SHARDS=1):
        variants["a shard budget of 1"] = _outcome(partial(_parsed, subject, raw, identity))

    both = _curation(subject, work / "two", second=True)
    copied = json.loads(json.dumps(shards))
    resized = json.loads(json.dumps(shards))
    resized[0]["size_bytes"] += 1
    tables = {
        "both tables": _v3(both, _partition(DATASET, shards), _partition(COPY, copied)),
        "in reverse order": _v3(both, _partition(COPY, copied), _partition(DATASET, shards)),
        "one table of two": _v3(both, _partition(DATASET, shards)),
        "conflicting shard sizes": _v3(
            both, _partition(DATASET, shards), _partition(COPY, resized)
        ),
    }
    two: dict[str, Any] = {name: _parse(subject, value) for name, value in tables.items()}
    with _swapped(partitioned, MAX_SHARDS=3):
        two["a shard budget below the batch's"] = _parse(subject, tables["both tables"])
    return {
        "manifest keys": list(manifest),
        "manifest": raw.decode("utf-8"),
        "catalog_sha256": identity,
        "set identity": manifest["tables"][0]["partition_set_sha256"],
        "key": partitioned._manifest_key(identity),
        "entries": [
            {
                "describe": entry.describe(),
                "source": entry.source.describe(),
                "partition_column": entry.partition_column,
                "partition_set_sha256": entry.partition_set_sha256,
                "shards": [shard.describe() for shard in entry.shards],
            }
            for entry in entries
        ],
        "variants": variants,
        "two tables": two,
    }


def _found(catalog: Any, query: str) -> list[str]:
    return [entry.source.definition.dataset_id for entry in catalog.search(query)]


def published(subject: Any, work: Path) -> dict[str, Any]:
    """Publication, discovery, selective loads, the offline cache and every refusal."""
    labels = _Labels()
    archive, cache = work / "archive", work / "cache"
    labels.path(archive, "<archive>")
    labels.path(cache, "<cache>")
    labels.path(work, "<work>")
    partitioned = subject.partitioned
    curation = _curation(subject, work / "batch")
    shards, paths = _shard_files(work / "shards")
    manifest = _v3(curation, _partition(DATASET, shards))
    raw = _canonical(manifest)
    identity = _sha(raw)
    pin = (DATASET, identity, manifest["tables"][0]["partition_set_sha256"])
    store = subject.LocalBlobStore(archive)
    publish = partitioned.publish_partitioned
    results: dict[str, Any] = {"publication": _outcome(lambda: publish(store, manifest, paths))}
    results["written"] = _listing(archive)
    results["replay"] = _outcome(lambda: publish(store, manifest, paths))
    catalog = partitioned.PartitionCatalog(cache, store=store)
    results["list"] = _outcome(lambda: [entry.describe() for entry in catalog.list()])
    results["searches"] = {
        query: _outcome(partial(_found, catalog, query))
        for query in ("example.observations", "PARTITIONED year", "2021 2020", "absent", "")
    }
    results["load 2021"] = _outcome(lambda: catalog.load(*pin, values=(2021,)))
    results["cache after one value"] = _listing(cache)
    results["load every value"] = _outcome(lambda: catalog.load(*pin))
    offline = partitioned.PartitionCatalog(cache)
    results["offline list"] = _outcome(lambda: [entry.describe() for entry in offline.list()])
    results["offline load"] = _outcome(lambda: offline.load(*pin, values=(2021, 2020)))
    one = partitioned.PartitionCatalog(work / "one-value", store=store)
    one.load(*pin, values=(2020,))
    corrupt = work / "corrupt"
    partitioned.PartitionCatalog(corrupt, store=store).load(*pin)
    (corrupt / "parquet" / "v1" / f"{shards[1]['sha256']}.parquet").write_bytes(b"bad")
    results["load refusals"] = {
        "a value twice": _outcome(lambda: catalog.load(*pin, values=(2020, 2020))),
        "a value True": _outcome(lambda: catalog.load(*pin, values=(True,))),
        "an absent value": _outcome(lambda: catalog.load(*pin, values=(1900,))),
        "another dataset": _outcome(lambda: catalog.load("example.other", *pin[1:])),
        "another partition set": _outcome(lambda: catalog.load(*pin[:2], "f" * 64)),
        "an uppercase partition set": _outcome(lambda: catalog.load(*pin[:2], pin[2].upper())),
        "an uppercase catalogue": _outcome(lambda: catalog.load(DATASET, identity.upper(), pin[2])),
        "an unknown catalogue offline": _outcome(lambda: offline.load(DATASET, "e" * 64, pin[2])),
        "a shard not cached offline": _outcome(
            lambda: partitioned.PartitionCatalog(work / "one-value").load(*pin, values=(2021,))
        ),
        "a corrupt cached shard": _outcome(
            lambda: partitioned.PartitionCatalog(corrupt, store=store).load(*pin, values=(2021,))
        ),
        "a corrupt cached shard offline": _outcome(
            lambda: partitioned.PartitionCatalog(corrupt).load(*pin)
        ),
    }

    def remote(name: str, objects: dict[str, bytes]) -> Any:
        root = work / name
        for key, payload in objects.items():
            (root / key).parent.mkdir(parents=True, exist_ok=True)
            (root / key).write_bytes(payload)
        return subject.LocalBlobStore(root)

    genuine = {f"parquet/v1/{_sha(payload)}.parquet": payload for _, _, payload in SHARDS}
    changed_shard = {f"parquet/v1/{shards[0]['sha256']}.parquet": b"x" * shards[0]["size_bytes"]}
    altered = remote("changed catalogue", {**genuine, f"catalog/v3/{identity}.json": raw[:-2]})
    changed = remote(
        "changed shard", {**genuine, **changed_shard, f"catalog/v3/{identity}.json": raw}
    )
    unexpected = remote("unexpected", {"catalog/v3/notes.json": b"{}"})
    with _swapped(partitioned, MAX_CATALOGUES=0):
        budget = _outcome(lambda: [entry.describe() for entry in catalog.list()])
    results["remote refusals"] = {
        "a changed catalogue": _outcome(
            lambda: partitioned.PartitionCatalog(work / "c1", store=altered).load(*pin)
        ),
        "a changed shard": _outcome(
            lambda: partitioned.PartitionCatalog(work / "c2", store=changed).load(*pin)
        ),
        "an unexpected catalogue object": _outcome(
            lambda: partitioned.PartitionCatalog(work / "c3", store=unexpected).list()
        ),
        "a discovery budget of 0": budget,
        "caches": {name: _listing(work / name) for name in ("c1", "c2", "c3")},
    }

    def refused(name: str, staged: dict[str, Path], value: Any = None, **existing: bytes) -> Any:
        root = work / "refused" / name
        for key, payload in existing.items():
            (root / key).parent.mkdir(parents=True, exist_ok=True)
            (root / key).write_bytes(payload)
        before = _listing(root)
        outcome = _outcome(lambda: publish(subject.LocalBlobStore(root), value or manifest, staged))
        return {"outcome": outcome, "before": before, "after": _listing(root)}

    other = work / "other.bin"
    other.write_bytes(b"other bytes")
    first = shards[0]["sha256"]
    results["publication refusals"] = {
        "a staged shard missing": refused("missing", {first: paths[first]}),
        "a staged shard extra": refused("extra", {**paths, "e" * 64: other}),
        "a staged shard changed": refused("changed", {**paths, first: other}),
        "an existing shard differs": refused(
            "existing shard", paths, **{f"parquet/v1/{first}.parquet": b"other bytes"}
        ),
        "an existing catalogue differs": refused(
            "existing catalogue", paths, **{f"catalog/v3/{identity}.json": b"{}\n"}
        ),
        "an existing identical shard": refused(
            "existing identical shard", paths, **{f"parquet/v1/{first}.parquet": SHARDS[0][2]}
        ),
        "an invalid catalogue": refused("invalid", paths, {**manifest, "family": "generic-silver"}),
    }
    results["archive"] = _listing(archive)
    results["cache"] = _listing(cache)
    shown: dict[str, Any] = labels.shown(results)
    return shown


def command(subject: Any, work: Path) -> dict[str, Any]:
    """The partitioned-data command without staging, and ``--include-partitioned``."""
    labels = _Labels()
    archive, remote, cache = work / "archive", work / "remote", work / "cache"
    for path, label in (
        (archive, "<archive>"),
        (remote, "<remote>"),
        (cache, "<cache>"),
        (work, "<work>"),
    ):
        labels.path(path, label)
    partitioned = subject.partitioned
    batch = _batch(subject, work / "batch")
    curation = subject.generic.prepare_generic_manifest(**_selection(batch))[0]
    shards, paths = _shard_files(work / "shards")
    manifest = _v3(curation, _partition(DATASET, shards))
    identity = _sha(_canonical(manifest))
    legacy = subject.fixtures / "archive_v1"
    (legacy_catalogue,) = (legacy / "catalog" / "v1").glob("*.json")
    legacy_manifest = json.loads(legacy_catalogue.read_bytes())
    legacy_candidates = tuple(
        subject.catalogue.Candidate(
            table, legacy / "parquet" / "v1" / f"{table['parquet_sha256']}.parquet"
        )
        for table in legacy_manifest["tables"]
    )
    for root in (archive, remote):
        store = subject.LocalBlobStore(root)
        partitioned.publish_partitioned(store, manifest, paths)
        subject.catalogue.publish_catalogue(store, legacy_manifest, legacy_candidates)
    local = ["--backend", "local", "--archive-root", str(archive), "--cache-root", str(cache)]
    pin = [
        "--dataset-id",
        DATASET,
        "--catalog-sha256",
        identity,
        "--partition-set-sha256",
        manifest["tables"][0]["partition_set_sha256"],
    ]
    selection = _arguments(batch)
    runs: list[tuple[str, list[str], Mapping[str, str]]] = [
        ("help", ["--help"], {}),
        ("no operation", [], {}),
        ("an unknown option", ["list", "--unknown"], {}),
        ("list", ["list", *local], {}),
        ("search", ["search", "--query", "observations 2021", *local], {}),
        ("search, no match", ["search", "--query", "absent", *local], {}),
        ("search, blank", ["search", "--query", "  ", *local], {}),
        ("search, no query", ["search", *local], {}),
        ("load one value", ["load", *pin, "--partition-value", "2021", *local], {}),
        (
            "load offline",
            ["load", *pin, "--partition-value", "2021", "--cache-root", str(cache)],
            {},
        ),
        (
            "load offline, a value not cached",
            ["load", *pin, "--partition-value", "2020", "--cache-root", str(cache)],
            {},
        ),
        ("load every value", ["load", *pin, *local], {}),
        ("load, no partition set", ["load", *pin[:4], *local], {}),
        ("load, an absent value", ["load", *pin, "--partition-value", "1900", *local], {}),
        (
            "load, a value twice",
            ["load", *pin, "--partition-value", "2021", "--partition-value", "2021", *local],
            {},
        ),
        ("load, a value not an integer", ["load", *pin, "--partition-value", "x", *local], {}),
        ("load, a latest catalogue", ["load", *pin[:3], "latest", *pin[4:], *local], {}),
        ("list --apply", ["list", *local, "--apply"], {}),
        ("archive --apply offline", ["archive", *selection, "--apply"], {}),
        ("archive, no selection", ["archive", *local], {}),
        ("archive, no partition", ["archive", *selection], {}),
        (
            "archive, a partition without a column",
            ["archive", *selection, "--partition", DATASET],
            {},
        ),
        (
            "archive, a partition of another table",
            ["archive", *selection, "--partition", f"{DATASET}=year", "--partition", "x=year"],
            {},
        ),
        (
            "archive, another partition table twice",
            ["archive", *selection, "--partition", "x=year", "--partition", "x=value"],
            {},
        ),
        (
            "archive, an unknown curation manifest",
            [
                "archive",
                *selection[:3],
                "e" * 64,
                *selection[4:],
                "--partition",
                f"{DATASET}=year",
            ],
            {},
        ),
        ("archive, a rows-per-shard not an integer", ["archive", "--rows-per-shard", "x"], {}),
        ("list, local without a root", ["list", "--backend", "local"], {}),
        (
            "list, a missing local root",
            ["list", "--backend", "local", "--archive-root", str(work / "absent")],
            {},
        ),
        ("list, r2 without settings", ["list", "--backend", "r2"], {}),
        ("list, r2 as reader", ["list", "--backend", "r2", "--cache-root", str(cache)], READER),
        (
            "list, r2 with explicit location",
            [
                "list",
                "--backend",
                "r2",
                "--r2-bucket",
                "example-other",
                "--r2-endpoint",
                _ENDPOINT,
                "--cache-root",
                str(cache),
            ],
            {key: value for key, value in READER.items() if "BUCKET" not in key},
        ),
        (
            "load, r2",
            ["load", *pin, "--backend", "r2", "--cache-root", str(work / "r2-cache")],
            READER,
        ),
    ]
    archive_runs: list[tuple[str, list[str], Mapping[str, str]]] = [
        ("list", ["list", "--include-partitioned", *local], {}),
        ("search", ["search", "--query", "partitioned", "--include-partitioned", *local], {}),
        ("search, both", ["search", "--query", "example", "--include-partitioned", *local], {}),
        ("list offline", ["list", "--include-partitioned", "--cache-root", str(cache)], {}),
        ("list, without the option", ["list", *local], {}),
        ("load", ["load", "--include-partitioned", *local], {}),
        ("archive-generic", ["archive-generic", "--include-partitioned", *selection], {}),
        (
            "list, r2 as reader",
            ["list", "--include-partitioned", "--backend", "r2", "--cache-root", str(cache)],
            READER,
        ),
    ]
    results: dict[str, Any] = {}
    recorder = _Store(subject, labels, remote)
    with (
        _swapped(subject.partitioned_cli, _store=recorder.open),
        _swapped(subject.cli, resolve_object_store=recorder.resolved),
    ):
        for name, arguments, environ in runs:
            recorder.calls.clear()
            result = _command(subject.partitioned_cli.main, arguments, environ=environ)
            results[name] = labels.shown({**result, "storage": recorder.calls})
            results[f"{name}: files"] = labels.shown(
                {"archive": _listing(archive), "remote": _listing(remote), "cache": _listing(cache)}
            )
        defaults: list[Any] = []

        def partition_catalog(cache_root: Path, *, store: Any = None) -> Any:
            defaults.append(cache_root.relative_to(Path.home()).as_posix())
            return partitioned.PartitionCatalog(work / "default-cache", store=store)

        with _swapped(subject.partitioned_cli, PartitionCatalog=partition_catalog):
            results["the default cache"] = {
                **_command(subject.partitioned_cli.main, ["list"]),
                "cache roots": defaults,
            }
    with (
        _operations(subject),
        _swapped(subject.cli, _store=recorder.open, resolve_object_store=recorder.resolved),
    ):
        for name, arguments, environ in archive_runs:
            recorder.calls.clear()
            result = _command(subject.cli.main, arguments, environ=environ)
            results[f"include partitioned: {name}"] = labels.shown(
                {**result, "storage": recorder.calls}
            )
    results["cache"] = labels.shown(_listing(cache))
    return results


class _Logged:
    """A DuckDB connection that records every statement and its parameters."""

    def __init__(self, connection: Any, log: list[Any]) -> None:
        self.connection = connection
        self.log = log

    def execute(self, query: str, parameters: Any = None) -> Any:
        self.log.append([query, parameters])
        if parameters is None:
            return self.connection.execute(query)
        return self.connection.execute(query, parameters)

    def close(self) -> None:
        self.log.append(["close"])
        self.connection.close()


def _months(subject: Any, work: Path) -> dict[str, Any]:
    """A batch of nine rows over three years, written by DuckDB: grain (year, month)."""
    work.mkdir(parents=True)
    path = work / "months.parquet"
    rows = [(2020, month) for month in range(1, 6)] + [(2021, 1), (2021, 2), (2021, 3), (2022, 1)]
    values = ", ".join(
        f"({year}, {month}, {month * 1.5 if month != 2 else 'NULL'})" for year, month in rows
    )
    connection = import_module("duckdb").connect(":memory:")
    try:
        connection.execute("SET threads = 1")
        connection.execute(
            "COPY (SELECT year::INTEGER AS year, month::INTEGER AS month, value::DOUBLE AS value "
            f"FROM (VALUES {values}) AS t(year, month, value) ORDER BY year, month) "
            "TO ? (FORMAT PARQUET, COMPRESSION zstd)",
            [str(path)],
        )
    finally:
        connection.close()
    columns = [
        {"name": "year", "type": "INTEGER", "nullable": False},
        {"name": "month", "type": "INTEGER", "nullable": False},
        {"name": "value", "type": "DOUBLE", "nullable": True},
    ]
    return _batch(
        subject,
        work,
        parquet=path.read_bytes(),
        columns=columns,
        grain=("year", "month"),
        rows=len(rows),
    )


def staged(subject: Any, work: Path) -> dict[str, Any]:
    """Shards that DuckDB writes: boundaries, bisection, SQL, staging files and the command."""
    labels = _Labels()
    labels.path(work, "<work>")
    partitioned = subject.partitioned
    duckdb = import_module("duckdb")
    batch = _months(subject, work / "months")
    labels.add(batch["parquet"], "<source parquet>")
    labels.add(batch["identity"], "<curation manifest>")
    curation, plan = subject.generic.prepare_generic_manifest(**_selection(batch))
    results: dict[str, Any] = {}
    dependent: dict[str, Any] = {}

    def stage(name: str, columns: dict[str, str] | None = None, **options: Any) -> Any:
        directory = work / "stages" / name
        directory.mkdir(parents=True, exist_ok=True)
        labels.path(directory, f"<stage {name}>")
        manifest, paths = partitioned.prepare_partitioned(
            curation,
            plan,
            batch["root"],
            directory,
            {DATASET: "year"} if columns is None else columns,
            **options,
        )
        raw = subject.catalogue.canonical(manifest)
        (table,) = manifest["tables"]
        dependent[name] = {
            "manifest": raw.decode("utf-8"),
            "catalog_sha256": _sha(raw),
            "shards": table["shards"],
            "staged": labels.shown(_listing(directory)),
        }
        return {
            "manifest keys": list(manifest),
            "column": table["column"],
            "boundaries": _boundaries(table["shards"]),
            "staged shards": labels.shown(
                [
                    paths[shard["sha256"]].relative_to(directory).as_posix()
                    for shard in table["shards"]
                ]
            ),
            "the curation manifest is kept": manifest["curation"] == curation,
        }

    log: list[Any] = []
    connections: list[Any] = []

    def connect(database: str, *, config: dict[str, Any]) -> Any:
        connections.append([database, config])
        return _Logged(duckdb.connect(database, config=config), log)

    with _swapped(partitioned, import_module=lambda name: SimpleNamespace(connect=connect)):
        results["by year, 2 rows per shard"] = _outcome(partial(stage, "by year", rows_per_shard=2))
    results["connections"] = labels.shown(connections)
    results["statements"] = labels.shown(log)
    results["by year"] = _outcome(partial(stage, "by year, default"))
    results["by month"] = _outcome(partial(stage, "by month", {DATASET: "month"}))
    results["one row per shard"] = _outcome(partial(stage, "one row", rows_per_shard=1))
    refusals: dict[str, dict[str, Any]] = {
        "rows per shard 0": {"rows_per_shard": 0},
        "rows per shard 1000001": {"rows_per_shard": 1_000_001},
        "rows per shard True": {"rows_per_shard": True},
        "a byte budget of 0": {"max_bytes": 0},
        "a byte budget over the artifact budget": {"max_bytes": 64 * 1024 * 1024 + 1},
        "a byte budget of 1": {"max_bytes": 1},
    }
    for name, options in refusals.items():
        results[name] = _outcome(partial(stage, name, **options))
    for name, columns in (
        ("no partition column", {}),
        ("another table", {DATASET: "year", COPY: "year"}),
        ("a nullable column", {DATASET: "value"}),
        ("an absent column", {DATASET: "missing"}),
    ):
        results[name] = _outcome(partial(stage, name, columns))
    with _swapped(partitioned, MAX_SHARDS=2):
        results["a shard budget below the years"] = _outcome(partial(stage, "budget 2"))
    with _swapped(partitioned, MAX_SHARDS=3):
        results["a shard budget below the shards"] = _outcome(
            partial(stage, "budget 3", rows_per_shard=2)
        )
    existing = work / "stages" / "existing" / "0"
    existing.mkdir(parents=True)
    # The message names the directory in the platform's own words: only its type is kept.
    results["an existing stage directory"] = _kind(partial(stage, "existing"))
    source = batch["root"] / "parquet" / f"{batch['parquet']}.parquet"
    original = source.read_bytes()
    source.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
    results["a changed source"] = _outcome(partial(stage, "changed source"))
    source.write_bytes(original)

    # Bisection with sizes of 100 bytes a row, so that its boundaries depend on rows only.
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            "CREATE TABLE ranked AS SELECT i::INTEGER AS id, 2020::INTEGER AS year, "
            "i AS ordinal FROM range(1, 18) t(i)"
        )
        real = partitioned._digest

        def sized(path: Path) -> tuple[str, int]:
            digest, _ = real(path)
            query = "SELECT count(*) FROM read_parquet(?)"
            return digest, 100 * int(connection.execute(query, [str(path)]).fetchone()[0])

        def bisect(name: str, max_bytes: int, remaining: int) -> Any:
            directory = work / "bisect" / name
            directory.mkdir(parents=True)
            labels.path(directory, f"<bisect {name}>")
            shards: list[Any] = []
            paths: list[Path] = []
            statements: list[Any] = []
            logged = _Logged(connection, statements)
            with _swapped(partitioned, _digest=sized):
                outcome = _outcome(
                    lambda: partitioned._write_range(
                        logged,
                        directory,
                        "id, year",
                        "ordinal",
                        2020,
                        1,
                        17,
                        shards,
                        paths,
                        0,
                        max_bytes,
                        remaining,
                    )
                )
            return labels.shown(
                {
                    "next part": outcome,
                    "boundaries": [[shard.value, shard.part, shard.rows] for shard in shards],
                    "sizes": [shard.size_bytes for shard in shards],
                    "paths": [path.name for path in paths],
                    "staged": _listing(directory),
                    "statements": statements,
                }
            )

        results["bisection to 4 rows"] = bisect("4 rows", 450, 1024)
        results["bisection to 1 row"] = bisect("1 row", 100, 1024)
        results["bisection over the shard budget"] = bisect("budget", 450, 3)
        results["bisection below one row"] = bisect("below", 99, 1024)
    finally:
        connection.close()

    # The lab's own test: 512 incompressible rows and 4 KiB shards.
    connection = duckdb.connect(":memory:")
    try:
        connection.execute(
            "CREATE TABLE ranked AS SELECT i::INTEGER AS id, 2020::INTEGER AS year, "
            "sha256(i::VARCHAR) AS value, i AS ordinal FROM range(1, 513) t(i)"
        )
        directory = work / "bisect" / "4 KiB"
        directory.mkdir(parents=True)
        shards: list[Any] = []
        paths: list[Path] = []
        next_part = partitioned._write_range(
            connection,
            directory,
            "id, year, value",
            "ordinal",
            2020,
            1,
            512,
            shards,
            paths,
            0,
            4096,
            1024,
        )
        dependent["bisection to 4 KiB"] = {
            "next part": next_part,
            "shards": [shard.describe() for shard in shards],
            "paths": [path.name for path in paths],
        }
        results["bisection to 4 KiB"] = {
            "rows": sum(shard.rows for shard in shards),
            "every shard fits": all(shard.size_bytes <= 4096 for shard in shards),
            "values": sorted({shard.value for shard in shards}),
        }
    finally:
        connection.close()

    # The command: a plan, local and R2 publication, and the scratch directories it uses.
    archive, remote, scratch = work / "archive", work / "remote", work / "scratch"
    for path, label in ((archive, "<archive>"), (remote, "<remote>"), (scratch, "<scratch>")):
        labels.path(path, label)
    scratch.mkdir()
    partition = ["--partition", f"{DATASET}=year", "--rows-per-shard", "2"]
    archive_arguments = ["archive", *_arguments(batch), *partition]
    local = ["--backend", "local", "--archive-root", str(archive)]
    runs: list[tuple[str, list[str], Mapping[str, str]]] = [
        ("plan", [*archive_arguments, "--scratch-root", str(scratch)], {}),
        ("plan, r2", [*archive_arguments, "--backend", "r2", "--scratch-root", str(scratch)], {}),
        ("plan, 1 row per shard", [*archive_arguments, "--rows-per-shard", "1"], {}),
        ("publish", [*archive_arguments, *local, "--apply"], {}),
        ("publish again", [*archive_arguments, *local, "--apply"], {}),
        ("publish, r2 as reader", [*archive_arguments, "--backend", "r2", "--apply"], READER),
        ("publish, r2", [*archive_arguments, "--backend", "r2", "--apply"], PUBLISHER),
        ("plan, a byte budget of 1", [*archive_arguments, "--max-shard-bytes", "1"], {}),
        ("plan, a nullable column", [*archive_arguments, "--partition", "x=value"], {}),
        (
            "plan, a missing scratch root",
            [*archive_arguments, "--scratch-root", str(work / "absent")],
            {},
        ),
    ]
    temporary: list[Any] = []

    def temporary_directory(**options: Any) -> Any:
        temporary.append({key: str(value) for key, value in options.items()})
        return tempfile.TemporaryDirectory(**options)

    recorder = _Store(subject, labels, remote)
    stand_in = SimpleNamespace(TemporaryDirectory=temporary_directory)
    with (
        _swapped(subject.partitioned_cli, _store=recorder.open, tempfile=stand_in),
        _swapped(subject.cli, resolve_object_store=recorder.resolved),
    ):
        for name, arguments, environ in runs:
            recorder.calls.clear()
            temporary.clear()
            result = _command(subject.partitioned_cli.main, arguments, environ=environ)
            report = json.loads(result["stdout"]) if result["exit"] == 0 else None
            results[f"command: {name}"] = labels.shown(
                {
                    "exit": result["exit"],
                    "stderr": result["stderr"],
                    "report": _shape(report),
                    "storage": recorder.calls,
                    "temporary directories": temporary,
                    "scratch": _listing(scratch),
                }
            )
            dependent[f"command: {name}"] = labels.shown(
                {
                    "stdout": result["stdout"],
                    "archive": _listing(archive),
                    "remote": _listing(remote),
                }
            )
    results[PARQUET] = dependent
    return results


def scenarios() -> dict[str, Callable[[Any, Path], Any]]:
    return {
        "constants": constants,
        "manifests": manifests,
        "published": published,
        "command": command,
        "staged": staged,
    }


# End of the scenario code.

FROZEN: dict[str, Any] = {
    "constants": {
        "prefix": "catalog/v3",
        "max_shards": 1024,
        "max_source_bytes": 9223372036854775807,
        "default_rows": 250000,
        "shard fields": ["value", "part", "rows", "sha256", "size_bytes"],
        "shard": {
            "value": 2020,
            "part": 1,
            "rows": 2,
            "sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "size_bytes": 20,
        },
        "set hashes": {
            "three shards": "e9dfce3e2f3d49b23279571f31390161fc89afa081053ff81597b383412d87d8",
            "one shard": "ed2566ecebf3c08ee17e951cbb0fc91d5a86de06685c789462981852803cddd5",
            "another column": "8a36e3507e0a34bb199d42722954f0b0cc86931967efc85f521c2fb271b325b2",
            "no shards": "09344355efcc68351097a3a3667a635b65ac23768f34a1cead8f8af5dc4ca1e6",
        },
        "a set hash is the SHA-256 of its canonical inventory": True,
        "manifest keys": [
            "catalog/v3/0000000000000000000000000000000000000000000000000000000000000000.json",
            "catalog/v3/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee.json",
            "raised ResearchDataError: Expected a complete SHA-256.",
            "raised ResearchDataError: Expected a complete SHA-256.",
            "raised ResearchDataError: Expected a complete SHA-256.",
        ],
        "integers": [
            0,
            10,
            "raised ResearchDataError: Invalid partition count, value or byte size.",
            "raised ResearchDataError: Invalid partition count, value or byte size.",
            "raised ResearchDataError: Invalid partition count, value or byte size.",
            "raised ResearchDataError: Invalid partition count, value or byte size.",
            "raised ResearchDataError: Invalid partition count, value or byte size.",
            "raised ResearchDataError: Invalid partition count, value or byte size.",
        ],
        "objects": [
            {},
            {"a": 1},
            "raised ResearchDataError: Invalid partition metadata object.",
            "raised ResearchDataError: Invalid partition metadata object.",
        ],
        "items": [
            [{}],
            "raised ResearchDataError: Expected a nonempty partition inventory.",
            "raised ResearchDataError: Expected a nonempty partition inventory.",
            "raised ResearchDataError: Invalid partition metadata object.",
            "raised ResearchDataError: Expected a nonempty partition inventory.",
        ],
        "defaults": {
            "prepare_partitioned": {"rows_per_shard": 250000, "max_bytes": 67108864},
            "load": {"values": []},
            "main": {"environ": None},
        },
        "command description": (
            "Operate the shared partitioned Parquet archive with explicit immutable pins."
        ),
        "the command opens storage as the archive command does": True,
    },
    "manifests": {
        "manifest keys": ["schema_version", "family", "curation", "tables"],
        "manifest": (
            '{"curation":{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e72'
            '05cd09081","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
            '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","recipe_sha256":'
            '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry":'
            '{"commit":"0123456789abcdef0123456789abcdef01234567","repository":"DiogoRibeiro7/'
            'data"},"schema_version":2,"sources":[{"dataset_id":"example","description":"Reviewed '
            'source values","license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
            'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
            '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
            '"redistribution":"allowed","registry_commit":'
            '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example publisher",'
            '"snapshot":"2021","url":"https://example.org/source"},"title":"Example annual '
            'observations"}],"tables":[{"artifact":"parquet/'
            '1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734.parquet","columns":'
            '[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value","nullable":true,'
            '"type":"DOUBLE"}],"dataset_id":"example.observations","format":"csv","grain":["year"],'
            '"layer":"silver","model_version":1,"parquet_sha256":'
            '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","rows":2,"size_'
            'bytes":338,"sources":[{"dataset_id":"example","path":"datasets/example/raw/'
            'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e64'
            '6ac043","size_bytes":26}]}],"vintage_sha256":'
            '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"},"family":'
            '"partitioned-silver","schema_version":3,"tables":[{"column":"year","dataset_id":'
            '"example.observations","partition_set_sha256":'
            '"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62","shards":[{"part":'
            '0,"rows":1,"sha256":"377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"'
            ',"size_bytes":28,"value":2020},{"part":0,"rows":1,"sha256":'
            '"5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13","size_bytes":28,'
            '"value":2021}]}]}\n'
        ),
        "catalog_sha256": "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114",
        "set identity": "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62",
        "key": "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
        "entries": [
            {
                "describe": {
                    "dataset_id": "example.observations",
                    "model_version": 1,
                    "layer": "silver",
                    "description": "Example annual observations",
                    "columns": [
                        {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                        {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
                    ],
                    "grain": ["year"],
                    "year_column": None,
                    "geography_column": None,
                    "first_year": None,
                    "last_year": None,
                    "geographies": [],
                    "rows": 2,
                    "size_bytes": 56,
                    "catalog_sha256": (
                        "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                    ),
                    "vintage_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "sources": [
                        {
                            "dataset_id": "example",
                            "description": "Reviewed source values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/"
                                "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                "metadata.yaml"
                            ),
                            "redistribution": "allowed",
                            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2021",
                                "url": "https://example.org/source",
                            },
                            "title": "Example annual observations",
                            "objects": [
                                {
                                    "dataset_id": "example",
                                    "path": "datasets/example/raw/observations.csv",
                                    "sha256": (
                                        "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e64"
                                        "6ac043"
                                    ),
                                    "size_bytes": 26,
                                }
                            ],
                        }
                    ],
                    "registry_repository": "DiogoRibeiro7/data",
                    "model_sql_sha256": None,
                    "postgres_relation": None,
                    "state": "archived_partitioned_parquet",
                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                    "curation_manifest_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "inventory_sha256": (
                        "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                    ),
                    "registry_catalog_sha256": (
                        "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                    ),
                    "recipe_sha256": (
                        "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"
                    ),
                    "engine_version": "v2.0.1",
                    "source_inputs": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/observations.csv",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        }
                    ],
                    "source_parquet_sha256": (
                        "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                    ),
                    "partition_set_sha256": (
                        "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
                    ),
                    "partition_column": "year",
                    "partition_values": [2020, 2021],
                    "shard_count": 2,
                },
                "source": {
                    "dataset_id": "example.observations",
                    "model_version": 1,
                    "layer": "silver",
                    "description": "Example annual observations",
                    "columns": [
                        {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                        {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
                    ],
                    "grain": ["year"],
                    "year_column": None,
                    "geography_column": None,
                    "first_year": None,
                    "last_year": None,
                    "geographies": [],
                    "rows": 2,
                    "size_bytes": 338,
                    "catalog_sha256": (
                        "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                    ),
                    "vintage_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "parquet_sha256": (
                        "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                    ),
                    "sources": [
                        {
                            "dataset_id": "example",
                            "description": "Reviewed source values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/"
                                "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                "metadata.yaml"
                            ),
                            "redistribution": "allowed",
                            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2021",
                                "url": "https://example.org/source",
                            },
                            "title": "Example annual observations",
                            "objects": [
                                {
                                    "dataset_id": "example",
                                    "path": "datasets/example/raw/observations.csv",
                                    "sha256": (
                                        "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e64"
                                        "6ac043"
                                    ),
                                    "size_bytes": 26,
                                }
                            ],
                        }
                    ],
                    "registry_repository": "DiogoRibeiro7/data",
                    "model_sql_sha256": None,
                    "postgres_relation": None,
                    "state": "archived_parquet",
                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                    "curation_manifest_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "inventory_sha256": (
                        "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                    ),
                    "registry_catalog_sha256": (
                        "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                    ),
                    "recipe_sha256": (
                        "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"
                    ),
                    "engine_version": "v2.0.1",
                    "source_inputs": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/observations.csv",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        }
                    ],
                },
                "partition_column": "year",
                "partition_set_sha256": (
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
                ),
                "shards": [
                    {
                        "value": 2020,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                        ),
                        "size_bytes": 28,
                    },
                    {
                        "value": 2021,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                        ),
                        "size_bytes": 28,
                    },
                ],
            }
        ],
        "variants": {
            "unchanged": [
                [
                    "example.observations",
                    "year",
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62",
                    [
                        {
                            "value": 2020,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2021,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ]
            ],
            "no family": "raised ResearchDataError: Invalid partition catalogue envelope.",
            "an extra key": "raised ResearchDataError: Invalid partition catalogue envelope.",
            "schema version 2": "raised ResearchDataError: Invalid partition catalogue envelope.",
            "schema version True": (
                "raised ResearchDataError: Invalid partition catalogue envelope."
            ),
            "schema version 3.0": "raised ResearchDataError: Invalid partition catalogue envelope.",
            "another family": "raised ResearchDataError: Invalid partition catalogue envelope.",
            "curation not an object": (
                "raised ResearchDataError: Invalid partition metadata object."
            ),
            "curation unbound": (
                "raised ResearchDataError: Generic catalogue does not bind the curation manifest."
            ),
            "curation schema version 1": (
                "raised ResearchDataError: Invalid generic catalogue envelope."
            ),
            "tables empty": "raised ResearchDataError: Expected a nonempty partition inventory.",
            "tables an object": (
                "raised ResearchDataError: Expected a nonempty partition inventory."
            ),
            "a table not an object": "raised ResearchDataError: Invalid partition metadata object.",
            "a table key missing": (
                "raised ResearchDataError: Unexpected partitioned table metadata."
            ),
            "a table key added": "raised ResearchDataError: Unexpected partitioned table metadata.",
            "an unknown dataset": (
                "raised ResearchDataError: Unknown or duplicate partitioned table."
            ),
            "a dataset ID not text": (
                "raised ResearchDataError: Unknown or duplicate partitioned table."
            ),
            "a column not text": (
                "raised ResearchDataError: Unknown or duplicate partitioned table."
            ),
            "a duplicated table": (
                "raised ResearchDataError: Unknown or duplicate partitioned table."
            ),
            "a nullable column": (
                "raised ResearchDataError: Partition column must be a nonnullable integer."
            ),
            "an absent column": (
                "raised ResearchDataError: Partition column must be a nonnullable integer."
            ),
            "shards empty": "raised ResearchDataError: Expected a nonempty partition inventory.",
            "shards an object": (
                "raised ResearchDataError: Expected a nonempty partition inventory."
            ),
            "a shard key missing": "raised ResearchDataError: Unexpected shard metadata.",
            "a shard key added": "raised ResearchDataError: Unexpected shard metadata.",
            "a value True": (
                "raised ResearchDataError: Invalid partition count, value or byte size."
            ),
            "a value as text": (
                "raised ResearchDataError: Invalid partition count, value or byte size."
            ),
            "a value of 2**63": (
                "raised ResearchDataError: Invalid partition count, value or byte size."
            ),
            "a value of -2**63": [
                [
                    "example.observations",
                    "year",
                    "4b50adec535074e376a08e8c37b8770ca0615eb72c39b6d722aa0316b80ebea9",
                    [
                        {
                            "value": -9223372036854775808,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2021,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ]
            ],
            "part 1 first": "raised ResearchDataError: Duplicate or unordered partition shard.",
            "part 1024": "raised ResearchDataError: Invalid partition count, value or byte size.",
            "a second part": [
                [
                    "example.observations",
                    "year",
                    "4a2282157c1a9f780f2964355b8fd1edd508bfba5d4ef02899e5ac604e1a6277",
                    [
                        {
                            "value": 2020,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2020,
                            "part": 1,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ]
            ],
            "a part skipped": "raised ResearchDataError: Duplicate or unordered partition shard.",
            "rows 0": "raised ResearchDataError: Invalid partition count, value or byte size.",
            "rows over the table's": (
                "raised ResearchDataError: Invalid partition count, value or byte size."
            ),
            "rows that differ in total": (
                "raised ResearchDataError: Partition row counts differ from the original table."
            ),
            "an uppercase digest": "raised ResearchDataError: Expected a complete SHA-256.",
            "a short digest": "raised ResearchDataError: Expected a complete SHA-256.",
            "size 0": "raised ResearchDataError: Invalid partition count, value or byte size.",
            "a size over the artifact budget": (
                "raised ResearchDataError: Invalid partition count, value or byte size."
            ),
            "a duplicated digest": (
                "raised ResearchDataError: Duplicate or unordered partition shard."
            ),
            "values out of order": (
                "raised ResearchDataError: Duplicate or unordered partition shard."
            ),
            "another set identity": "raised ResearchDataError: Partition set identity differs.",
            "an uppercase set identity": "raised ResearchDataError: Expected a complete SHA-256.",
            "the set identity of another column": (
                "raised ResearchDataError: Partition set identity differs."
            ),
            "indented": "raised ResearchDataError: Invalid partition catalogue envelope.",
            "another identity": (
                "raised ResearchDataError: Partition catalogue checksum or byte budget differs."
            ),
            "an uppercase identity": "raised ResearchDataError: Expected a complete SHA-256.",
            "a byte budget of its size": [
                [
                    "example.observations",
                    "year",
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62",
                    [
                        {
                            "value": 2020,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2021,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ]
            ],
            "a byte budget below its size": (
                "raised ResearchDataError: Partition catalogue checksum or byte budget differs."
            ),
            "a shard budget of 1": (
                "raised ResearchDataError: Partition inventory exceeds its shard budget."
            ),
        },
        "two tables": {
            "both tables": [
                [
                    "example.copy",
                    "year",
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62",
                    [
                        {
                            "value": 2020,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2021,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ],
                [
                    "example.observations",
                    "year",
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62",
                    [
                        {
                            "value": 2020,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2021,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ],
            ],
            "in reverse order": [
                [
                    "example.copy",
                    "year",
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62",
                    [
                        {
                            "value": 2020,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2021,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ],
                [
                    "example.observations",
                    "year",
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62",
                    [
                        {
                            "value": 2020,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16"
                            ),
                            "size_bytes": 28,
                        },
                        {
                            "value": 2021,
                            "part": 0,
                            "rows": 1,
                            "sha256": (
                                "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13"
                            ),
                            "size_bytes": 28,
                        },
                    ],
                ],
            ],
            "one table of two": (
                "raised ResearchDataError: Incomplete partitioned batch or shard budget exceeded."
            ),
            "conflicting shard sizes": "raised ResearchDataError: Conflicting shard sizes.",
            "a shard budget below the batch's": (
                "raised ResearchDataError: Incomplete partitioned batch or shard budget exceeded."
            ),
        },
    },
    "published": {
        "publication": {
            "catalog_sha256": "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "model_version": 1,
                    "layer": "silver",
                    "description": "Example annual observations",
                    "columns": [
                        {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                        {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
                    ],
                    "grain": ["year"],
                    "year_column": None,
                    "geography_column": None,
                    "first_year": None,
                    "last_year": None,
                    "geographies": [],
                    "rows": 2,
                    "size_bytes": 56,
                    "catalog_sha256": (
                        "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                    ),
                    "vintage_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "sources": [
                        {
                            "dataset_id": "example",
                            "description": "Reviewed source values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/"
                                "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                "metadata.yaml"
                            ),
                            "redistribution": "allowed",
                            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2021",
                                "url": "https://example.org/source",
                            },
                            "title": "Example annual observations",
                            "objects": [
                                {
                                    "dataset_id": "example",
                                    "path": "datasets/example/raw/observations.csv",
                                    "sha256": (
                                        "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e64"
                                        "6ac043"
                                    ),
                                    "size_bytes": 26,
                                }
                            ],
                        }
                    ],
                    "registry_repository": "DiogoRibeiro7/data",
                    "model_sql_sha256": None,
                    "postgres_relation": None,
                    "state": "archived_partitioned_parquet",
                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                    "curation_manifest_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "inventory_sha256": (
                        "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                    ),
                    "registry_catalog_sha256": (
                        "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                    ),
                    "recipe_sha256": (
                        "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"
                    ),
                    "engine_version": "v2.0.1",
                    "source_inputs": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/observations.csv",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        }
                    ],
                    "source_parquet_sha256": (
                        "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                    ),
                    "partition_set_sha256": (
                        "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
                    ),
                    "partition_column": "year",
                    "partition_values": [2020, 2021],
                    "shard_count": 2,
                }
            ],
            "shards_published": 2,
            "shards_reused": 0,
            "catalogue_published": True,
        },
        "written": [
            "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
            "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16.parquet",
            "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet",
        ],
        "replay": {
            "catalog_sha256": "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114",
            "tables": [
                {
                    "dataset_id": "example.observations",
                    "model_version": 1,
                    "layer": "silver",
                    "description": "Example annual observations",
                    "columns": [
                        {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                        {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
                    ],
                    "grain": ["year"],
                    "year_column": None,
                    "geography_column": None,
                    "first_year": None,
                    "last_year": None,
                    "geographies": [],
                    "rows": 2,
                    "size_bytes": 56,
                    "catalog_sha256": (
                        "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                    ),
                    "vintage_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "sources": [
                        {
                            "dataset_id": "example",
                            "description": "Reviewed source values",
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/"
                                "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                "metadata.yaml"
                            ),
                            "redistribution": "allowed",
                            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                            "source": {
                                "publisher": "Example publisher",
                                "snapshot": "2021",
                                "url": "https://example.org/source",
                            },
                            "title": "Example annual observations",
                            "objects": [
                                {
                                    "dataset_id": "example",
                                    "path": "datasets/example/raw/observations.csv",
                                    "sha256": (
                                        "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e64"
                                        "6ac043"
                                    ),
                                    "size_bytes": 26,
                                }
                            ],
                        }
                    ],
                    "registry_repository": "DiogoRibeiro7/data",
                    "model_sql_sha256": None,
                    "postgres_relation": None,
                    "state": "archived_partitioned_parquet",
                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                    "curation_manifest_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "inventory_sha256": (
                        "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                    ),
                    "registry_catalog_sha256": (
                        "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                    ),
                    "recipe_sha256": (
                        "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"
                    ),
                    "engine_version": "v2.0.1",
                    "source_inputs": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/observations.csv",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        }
                    ],
                    "source_parquet_sha256": (
                        "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                    ),
                    "partition_set_sha256": (
                        "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
                    ),
                    "partition_column": "year",
                    "partition_values": [2020, 2021],
                    "shard_count": 2,
                }
            ],
            "shards_published": 0,
            "shards_reused": 2,
            "catalogue_published": False,
        },
        "list": [
            {
                "dataset_id": "example.observations",
                "model_version": 1,
                "layer": "silver",
                "description": "Example annual observations",
                "columns": [
                    {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                    {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
                ],
                "grain": ["year"],
                "year_column": None,
                "geography_column": None,
                "first_year": None,
                "last_year": None,
                "geographies": [],
                "rows": 2,
                "size_bytes": 56,
                "catalog_sha256": (
                    "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                ),
                "vintage_sha256": (
                    "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                ),
                "sources": [
                    {
                        "dataset_id": "example",
                        "description": "Reviewed source values",
                        "license_name": "CC BY 4.0",
                        "license_url": "https://creativecommons.org/licenses/by/4.0/",
                        "metadata_url": (
                            "https://github.com/DiogoRibeiro7/data/blob/"
                            "0123456789abcdef0123456789abcdef01234567/datasets/example/metadata."
                            "yaml"
                        ),
                        "redistribution": "allowed",
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "source": {
                            "publisher": "Example publisher",
                            "snapshot": "2021",
                            "url": "https://example.org/source",
                        },
                        "title": "Example annual observations",
                        "objects": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/observations.csv",
                                "sha256": (
                                    "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac0"
                                    "43"
                                ),
                                "size_bytes": 26,
                            }
                        ],
                    }
                ],
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_partitioned_parquet",
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "curation_manifest_sha256": (
                    "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                ),
                "inventory_sha256": (
                    "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                ),
                "registry_catalog_sha256": (
                    "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                ),
                "recipe_sha256": "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb",
                "engine_version": "v2.0.1",
                "source_inputs": [
                    {
                        "dataset_id": "example",
                        "path": "datasets/example/raw/observations.csv",
                        "sha256": (
                            "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                        ),
                        "size_bytes": 26,
                    }
                ],
                "source_parquet_sha256": (
                    "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                ),
                "partition_set_sha256": (
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
                ),
                "partition_column": "year",
                "partition_values": [2020, 2021],
                "shard_count": 2,
            }
        ],
        "searches": {
            "example.observations": ["example.observations"],
            "PARTITIONED year": ["example.observations"],
            "2021 2020": ["example.observations"],
            "absent": [],
            "": ["example.observations"],
        },
        "load 2021": {
            "dataset_id": "example.observations",
            "model_version": 1,
            "layer": "silver",
            "description": "Example annual observations",
            "columns": [
                {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
            ],
            "grain": ["year"],
            "year_column": None,
            "geography_column": None,
            "first_year": None,
            "last_year": None,
            "geographies": [],
            "rows": 2,
            "size_bytes": 56,
            "catalog_sha256": "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
            "sources": [
                {
                    "dataset_id": "example",
                    "description": "Reviewed source values",
                    "license_name": "CC BY 4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "metadata_url": (
                        "https://github.com/DiogoRibeiro7/data/blob/"
                        "0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml"
                    ),
                    "redistribution": "allowed",
                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                    "source": {
                        "publisher": "Example publisher",
                        "snapshot": "2021",
                        "url": "https://example.org/source",
                    },
                    "title": "Example annual observations",
                    "objects": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/observations.csv",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        }
                    ],
                }
            ],
            "registry_repository": "DiogoRibeiro7/data",
            "model_sql_sha256": None,
            "postgres_relation": None,
            "state": "archived_partitioned_parquet",
            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
            "curation_manifest_sha256": (
                "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
            ),
            "inventory_sha256": "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3",
            "registry_catalog_sha256": (
                "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
            ),
            "recipe_sha256": "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb",
            "engine_version": "v2.0.1",
            "source_inputs": [
                {
                    "dataset_id": "example",
                    "path": "datasets/example/raw/observations.csv",
                    "sha256": "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043",
                    "size_bytes": 26,
                }
            ],
            "source_parquet_sha256": (
                "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
            ),
            "partition_set_sha256": (
                "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
            ),
            "partition_column": "year",
            "partition_values": [2020, 2021],
            "shard_count": 2,
            "selected_values": [2021],
            "selected_rows": 1,
            "selected_bytes": 28,
            "files": [
                {
                    "value": 2021,
                    "part": 0,
                    "rows": 1,
                    "sha256": "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13",
                    "size_bytes": 28,
                    "path": (
                        "<cache>/parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560b"
                        "e7bfdaa13.parquet"
                    ),
                }
            ],
        },
        "cache after one value": [
            "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
            "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet",
        ],
        "load every value": {
            "dataset_id": "example.observations",
            "model_version": 1,
            "layer": "silver",
            "description": "Example annual observations",
            "columns": [
                {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
            ],
            "grain": ["year"],
            "year_column": None,
            "geography_column": None,
            "first_year": None,
            "last_year": None,
            "geographies": [],
            "rows": 2,
            "size_bytes": 56,
            "catalog_sha256": "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
            "sources": [
                {
                    "dataset_id": "example",
                    "description": "Reviewed source values",
                    "license_name": "CC BY 4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "metadata_url": (
                        "https://github.com/DiogoRibeiro7/data/blob/"
                        "0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml"
                    ),
                    "redistribution": "allowed",
                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                    "source": {
                        "publisher": "Example publisher",
                        "snapshot": "2021",
                        "url": "https://example.org/source",
                    },
                    "title": "Example annual observations",
                    "objects": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/observations.csv",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        }
                    ],
                }
            ],
            "registry_repository": "DiogoRibeiro7/data",
            "model_sql_sha256": None,
            "postgres_relation": None,
            "state": "archived_partitioned_parquet",
            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
            "curation_manifest_sha256": (
                "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
            ),
            "inventory_sha256": "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3",
            "registry_catalog_sha256": (
                "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
            ),
            "recipe_sha256": "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb",
            "engine_version": "v2.0.1",
            "source_inputs": [
                {
                    "dataset_id": "example",
                    "path": "datasets/example/raw/observations.csv",
                    "sha256": "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043",
                    "size_bytes": 26,
                }
            ],
            "source_parquet_sha256": (
                "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
            ),
            "partition_set_sha256": (
                "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
            ),
            "partition_column": "year",
            "partition_values": [2020, 2021],
            "shard_count": 2,
            "selected_values": [2020, 2021],
            "selected_rows": 2,
            "selected_bytes": 56,
            "files": [
                {
                    "value": 2020,
                    "part": 0,
                    "rows": 1,
                    "sha256": "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16",
                    "size_bytes": 28,
                    "path": (
                        "<cache>/parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea2"
                        "90dbdee16.parquet"
                    ),
                },
                {
                    "value": 2021,
                    "part": 0,
                    "rows": 1,
                    "sha256": "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13",
                    "size_bytes": 28,
                    "path": (
                        "<cache>/parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560b"
                        "e7bfdaa13.parquet"
                    ),
                },
            ],
        },
        "offline list": [
            {
                "dataset_id": "example.observations",
                "model_version": 1,
                "layer": "silver",
                "description": "Example annual observations",
                "columns": [
                    {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                    {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
                ],
                "grain": ["year"],
                "year_column": None,
                "geography_column": None,
                "first_year": None,
                "last_year": None,
                "geographies": [],
                "rows": 2,
                "size_bytes": 56,
                "catalog_sha256": (
                    "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                ),
                "vintage_sha256": (
                    "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                ),
                "sources": [
                    {
                        "dataset_id": "example",
                        "description": "Reviewed source values",
                        "license_name": "CC BY 4.0",
                        "license_url": "https://creativecommons.org/licenses/by/4.0/",
                        "metadata_url": (
                            "https://github.com/DiogoRibeiro7/data/blob/"
                            "0123456789abcdef0123456789abcdef01234567/datasets/example/metadata."
                            "yaml"
                        ),
                        "redistribution": "allowed",
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "source": {
                            "publisher": "Example publisher",
                            "snapshot": "2021",
                            "url": "https://example.org/source",
                        },
                        "title": "Example annual observations",
                        "objects": [
                            {
                                "dataset_id": "example",
                                "path": "datasets/example/raw/observations.csv",
                                "sha256": (
                                    "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac0"
                                    "43"
                                ),
                                "size_bytes": 26,
                            }
                        ],
                    }
                ],
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_partitioned_parquet",
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "curation_manifest_sha256": (
                    "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                ),
                "inventory_sha256": (
                    "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                ),
                "registry_catalog_sha256": (
                    "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                ),
                "recipe_sha256": "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb",
                "engine_version": "v2.0.1",
                "source_inputs": [
                    {
                        "dataset_id": "example",
                        "path": "datasets/example/raw/observations.csv",
                        "sha256": (
                            "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                        ),
                        "size_bytes": 26,
                    }
                ],
                "source_parquet_sha256": (
                    "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                ),
                "partition_set_sha256": (
                    "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
                ),
                "partition_column": "year",
                "partition_values": [2020, 2021],
                "shard_count": 2,
            }
        ],
        "offline load": {
            "dataset_id": "example.observations",
            "model_version": 1,
            "layer": "silver",
            "description": "Example annual observations",
            "columns": [
                {"name": "year", "type": "INTEGER", "nullable": False, "unit": None},
                {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
            ],
            "grain": ["year"],
            "year_column": None,
            "geography_column": None,
            "first_year": None,
            "last_year": None,
            "geographies": [],
            "rows": 2,
            "size_bytes": 56,
            "catalog_sha256": "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
            "sources": [
                {
                    "dataset_id": "example",
                    "description": "Reviewed source values",
                    "license_name": "CC BY 4.0",
                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                    "metadata_url": (
                        "https://github.com/DiogoRibeiro7/data/blob/"
                        "0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml"
                    ),
                    "redistribution": "allowed",
                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                    "source": {
                        "publisher": "Example publisher",
                        "snapshot": "2021",
                        "url": "https://example.org/source",
                    },
                    "title": "Example annual observations",
                    "objects": [
                        {
                            "dataset_id": "example",
                            "path": "datasets/example/raw/observations.csv",
                            "sha256": (
                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043"
                            ),
                            "size_bytes": 26,
                        }
                    ],
                }
            ],
            "registry_repository": "DiogoRibeiro7/data",
            "model_sql_sha256": None,
            "postgres_relation": None,
            "state": "archived_partitioned_parquet",
            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
            "curation_manifest_sha256": (
                "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
            ),
            "inventory_sha256": "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3",
            "registry_catalog_sha256": (
                "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
            ),
            "recipe_sha256": "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb",
            "engine_version": "v2.0.1",
            "source_inputs": [
                {
                    "dataset_id": "example",
                    "path": "datasets/example/raw/observations.csv",
                    "sha256": "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043",
                    "size_bytes": 26,
                }
            ],
            "source_parquet_sha256": (
                "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
            ),
            "partition_set_sha256": (
                "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
            ),
            "partition_column": "year",
            "partition_values": [2020, 2021],
            "shard_count": 2,
            "selected_values": [2020, 2021],
            "selected_rows": 2,
            "selected_bytes": 56,
            "files": [
                {
                    "value": 2020,
                    "part": 0,
                    "rows": 1,
                    "sha256": "377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16",
                    "size_bytes": 28,
                    "path": (
                        "<cache>/parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea2"
                        "90dbdee16.parquet"
                    ),
                },
                {
                    "value": 2021,
                    "part": 0,
                    "rows": 1,
                    "sha256": "5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13",
                    "size_bytes": 28,
                    "path": (
                        "<cache>/parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560b"
                        "e7bfdaa13.parquet"
                    ),
                },
            ],
        },
        "load refusals": {
            "a value twice": (
                "raised ResearchDataError: Partition selections must be unique integers."
            ),
            "a value True": (
                "raised ResearchDataError: Partition selections must be unique integers."
            ),
            "an absent value": "raised ResearchDataError: Requested partition value is absent.",
            "another dataset": (
                "raised ResearchDataError: Partition pin differs from the exact catalogue."
            ),
            "another partition set": (
                "raised ResearchDataError: Partition pin differs from the exact catalogue."
            ),
            "an uppercase partition set": "raised ResearchDataError: Expected a complete SHA-256.",
            "an uppercase catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "an unknown catalogue offline": (
                "raised ResearchDataError: Partition catalogue is not in the offline cache."
            ),
            "a shard not cached offline": (
                "raised ResearchDataError: Partition shard is not in the offline cache."
            ),
            "a corrupt cached shard": (
                "raised ResearchDataError: Partition artifact checksum or size differs."
            ),
            "a corrupt cached shard offline": (
                "raised ResearchDataError: Partition artifact checksum or size differs."
            ),
        },
        "remote refusals": {
            "a changed catalogue": (
                "raised ResearchDataError: Partition catalogue checksum or byte budget differs."
            ),
            "a changed shard": (
                "raised ResearchDataError: Partition artifact checksum or size differs."
            ),
            "an unexpected catalogue object": (
                "raised ResearchDataError: Unexpected partition catalogue object."
            ),
            "a discovery budget of 0": (
                "raised ResearchDataError: Partition catalogue discovery exceeds its budget."
            ),
            "caches": {
                "c1": "<absent>",
                "c2": [
                    (
                        "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111"
                        "4.json"
                    )
                ],
                "c3": "<absent>",
            },
        },
        "publication refusals": {
            "a staged shard missing": {
                "outcome": (
                    "raised ResearchDataError: Staged shard inventory differs from catalogue."
                ),
                "before": "<absent>",
                "after": [],
            },
            "a staged shard extra": {
                "outcome": (
                    "raised ResearchDataError: Staged shard inventory differs from catalogue."
                ),
                "before": "<absent>",
                "after": [],
            },
            "a staged shard changed": {
                "outcome": "raised ResearchDataError: Partition artifact checksum or size differs.",
                "before": "<absent>",
                "after": [],
            },
            "an existing shard differs": {
                "outcome": "raised ResearchDataError: Existing immutable partition differs.",
                "before": [
                    (
                        "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee1"
                        "6.parquet"
                    )
                ],
                "after": [
                    (
                        "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee1"
                        "6.parquet"
                    )
                ],
            },
            "an existing catalogue differs": {
                "outcome": (
                    "raised ResearchDataError: Existing immutable partition catalogue differs."
                ),
                "before": [
                    (
                        "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111"
                        "4.json"
                    )
                ],
                "after": [
                    (
                        "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111"
                        "4.json"
                    )
                ],
            },
            "an existing identical shard": {
                "outcome": {
                    "catalog_sha256": (
                        "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                    ),
                    "tables": [
                        {
                            "dataset_id": "example.observations",
                            "model_version": 1,
                            "layer": "silver",
                            "description": "Example annual observations",
                            "columns": [
                                {
                                    "name": "year",
                                    "type": "INTEGER",
                                    "nullable": False,
                                    "unit": None,
                                },
                                {"name": "value", "type": "DOUBLE", "nullable": True, "unit": None},
                            ],
                            "grain": ["year"],
                            "year_column": None,
                            "geography_column": None,
                            "first_year": None,
                            "last_year": None,
                            "geographies": [],
                            "rows": 2,
                            "size_bytes": 56,
                            "catalog_sha256": (
                                "d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114"
                            ),
                            "vintage_sha256": (
                                "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                            ),
                            "sources": [
                                {
                                    "dataset_id": "example",
                                    "description": "Reviewed source values",
                                    "license_name": "CC BY 4.0",
                                    "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                    "metadata_url": (
                                        "https://github.com/DiogoRibeiro7/data/blob/"
                                        "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                        "metadata.yaml"
                                    ),
                                    "redistribution": "allowed",
                                    "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                                    "source": {
                                        "publisher": "Example publisher",
                                        "snapshot": "2021",
                                        "url": "https://example.org/source",
                                    },
                                    "title": "Example annual observations",
                                    "objects": [
                                        {
                                            "dataset_id": "example",
                                            "path": "datasets/example/raw/observations.csv",
                                            "sha256": (
                                                "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43b"
                                                "a1801e646ac043"
                                            ),
                                            "size_bytes": 26,
                                        }
                                    ],
                                }
                            ],
                            "registry_repository": "DiogoRibeiro7/data",
                            "model_sql_sha256": None,
                            "postgres_relation": None,
                            "state": "archived_partitioned_parquet",
                            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                            "curation_manifest_sha256": (
                                "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                            ),
                            "inventory_sha256": (
                                "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                            ),
                            "registry_catalog_sha256": (
                                "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                            ),
                            "recipe_sha256": (
                                "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"
                            ),
                            "engine_version": "v2.0.1",
                            "source_inputs": [
                                {
                                    "dataset_id": "example",
                                    "path": "datasets/example/raw/observations.csv",
                                    "sha256": (
                                        "c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e64"
                                        "6ac043"
                                    ),
                                    "size_bytes": 26,
                                }
                            ],
                            "source_parquet_sha256": (
                                "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                            ),
                            "partition_set_sha256": (
                                "bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62"
                            ),
                            "partition_column": "year",
                            "partition_values": [2020, 2021],
                            "shard_count": 2,
                        }
                    ],
                    "shards_published": 1,
                    "shards_reused": 1,
                    "catalogue_published": True,
                },
                "before": [
                    (
                        "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee1"
                        "6.parquet"
                    )
                ],
                "after": [
                    (
                        "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111"
                        "4.json"
                    ),
                    (
                        "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee1"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa1"
                        "3.parquet"
                    ),
                ],
            },
            "an invalid catalogue": {
                "outcome": "raised ResearchDataError: Invalid partition catalogue envelope.",
                "before": "<absent>",
                "after": [],
            },
        },
        "archive": [
            "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
            "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16.parquet",
            "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet",
        ],
        "cache": [
            "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
            "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16.parquet",
            "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet",
        ],
    },
    "command": {
        "help": {
            "exit": 0,
            "stdout": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\n\npositional arguments:\n  {archive,list,search,"
                "load}\n\noptions:\n  -h, --help            show this help message and exit\n  --"
                "backend {offline,local,r2}\n  --archive-root ARCHIVE_ROOT\n  --cache-root CACHE_"
                "ROOT\n  --r2-bucket R2_BUCKET\n  --r2-endpoint R2_ENDPOINT\n  --work-root WORK_"
                "ROOT\n  --curation-manifest-sha256 CURATION_MANIFEST_SHA256\n  --recipe RECIPE\n  "
                "--inventory-manifest INVENTORY_MANIFEST\n  --registry-catalog REGISTRY_CATALOG\n  "
                "--registry-commit REGISTRY_COMMIT\n  --partition TABLE=COLUMN\n  --rows-per-shard "
                "ROWS_PER_SHARD\n  --max-shard-bytes MAX_SHARD_BYTES\n  --scratch-root SCRATCH_"
                "ROOT\n  --query QUERY\n  --dataset-id DATASET_ID\n  --catalog-sha256 CATALOG_"
                "SHA256\n  --partition-set-sha256 PARTITION_SET_SHA256\n  --partition-value "
                "PARTITION_VALUE\n  --apply\n"
            ),
            "stderr": "",
            "storage": [],
        },
        "help: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": "<absent>",
        },
        "no operation": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: the "
                "following arguments are required: operation\n"
            ),
            "storage": [],
        },
        "no operation: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": "<absent>",
        },
        "an unknown option": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: "
                "unrecognized arguments: --unknown\n"
            ),
            "storage": [],
        },
        "an unknown option: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": "<absent>",
        },
        "list": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0'
                'bf0b1445e61114","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":'
                '56,"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"source_parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","sources":'
                '[{"dataset_id":"example","description":"Reviewed source values","license_name":'
                '"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/4.0/",'
                '"metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "list: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json"
            ],
        },
        "search": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0'
                'bf0b1445e61114","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":'
                '56,"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"source_parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","sources":'
                '[{"dataset_id":"example","description":"Reviewed source values","license_name":'
                '"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/4.0/",'
                '"metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "search: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json"
            ],
        },
        "search, no match": {
            "exit": 0,
            "stdout": '{"datasets":[]}\n',
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "search, no match: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json"
            ],
        },
        "search, blank": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: Supply "
                "a nonempty --query.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "search, blank: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json"
            ],
        },
        "search, no query": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: Supply "
                "a nonempty --query.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "search, no query: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json"
            ],
        },
        "load one value": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111'
                '4","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","files":[{"part":0,"path":"<cache>/parquet/v1/'
                '5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet","rows":'
                '1,"sha256":"5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13",'
                '"size_bytes":28,"value":2021}],"first_year":null,"geographies":[],"geography_'
                'column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"selected_bytes":28,"selected_'
                'rows":1,"selected_values":[2021],"shard_count":2,"size_bytes":56,"source_inputs":'
                '[{"dataset_id":"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14e'
                'c204f2288734","sources":[{"dataset_id":"example","description":"Reviewed source '
                'values","license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load one value: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load offline": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111'
                '4","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","files":[{"part":0,"path":"<cache>/parquet/v1/'
                '5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet","rows":'
                '1,"sha256":"5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13",'
                '"size_bytes":28,"value":2021}],"first_year":null,"geographies":[],"geography_'
                'column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"selected_bytes":28,"selected_'
                'rows":1,"selected_values":[2021],"shard_count":2,"size_bytes":56,"source_inputs":'
                '[{"dataset_id":"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14e'
                'c204f2288734","sources":[{"dataset_id":"example","description":"Reviewed source '
                'values","license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "offline",
                    "archive_root": None,
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load offline: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load offline, a value not cached": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [
                {
                    "backend": "offline",
                    "archive_root": None,
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load offline, a value not cached: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load every value": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111'
                '4","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","files":[{"part":0,"path":"<cache>/parquet/v1/'
                '377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16.parquet","rows":'
                '1,"sha256":"377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16",'
                '"size_bytes":28,"value":2020},{"part":0,"path":"<cache>/parquet/v1/'
                '5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet","rows":'
                '1,"sha256":"5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13",'
                '"size_bytes":28,"value":2021}],"first_year":null,"geographies":[],"geography_'
                'column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"selected_bytes":56,"selected_'
                'rows":2,"selected_values":[2020,2021],"shard_count":2,"size_bytes":56,"source_'
                'inputs":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca'
                '6a0f14ec204f2288734","sources":[{"dataset_id":"example","description":"Reviewed '
                'source values","license_name":"CC BY 4.0","license_url":"https://creativecommons.'
                'org/licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load every value: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load, no partition set": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: Select "
                "the exact dataset, catalogue and partition-set hashes.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load, no partition set: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load, an absent value": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load, an absent value: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load, a value twice": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load, a value twice: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load, a value not an integer": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: "
                "argument --partition-value: invalid int value: 'x'\n"
            ),
            "storage": [],
        },
        "load, a value not an integer: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load, a latest catalogue": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "load, a latest catalogue: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "list --apply": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: --"
                "apply requires archive and an explicit local or R2 backend.\n"
            ),
            "storage": [],
        },
        "list --apply: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive --apply offline": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: --"
                "apply requires archive and an explicit local or R2 backend.\n"
            ),
            "storage": [],
        },
        "archive --apply offline: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive, no selection": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: Select "
                "the exact verified Silver batch and partition columns.\n"
            ),
            "storage": [],
        },
        "archive, no selection: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive, no partition": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: Select "
                "the exact verified Silver batch and partition columns.\n"
            ),
            "storage": [],
        },
        "archive, no partition: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive, a partition without a column": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: Use a "
                "unique TABLE=COLUMN selection for each model.\n"
            ),
            "storage": [],
        },
        "archive, a partition without a column: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive, a partition of another table": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [],
        },
        "archive, a partition of another table: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive, another partition table twice": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: Use a "
                "unique TABLE=COLUMN selection for each model.\n"
            ),
            "storage": [],
        },
        "archive, another partition table twice: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive, an unknown curation manifest": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [],
        },
        "archive, an unknown curation manifest: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "archive, a rows-per-shard not an integer": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: data-platform-lab partitioned-data [-h] [--backend {offline,local,r2}]\n   "
                "                                       [--archive-root ARCHIVE_ROOT] [--cache-"
                "root CACHE_ROOT]\n                                          [--r2-bucket R2_"
                "BUCKET] [--r2-endpoint R2_ENDPOINT]\n                                          [--"
                "work-root WORK_ROOT]\n                                          [--curation-"
                "manifest-sha256 CURATION_MANIFEST_SHA256]\n                                       "
                "   [--recipe RECIPE]\n                                          [--inventory-"
                "manifest INVENTORY_MANIFEST]\n                                          [--"
                "registry-catalog REGISTRY_CATALOG]\n                                          [--"
                "registry-commit REGISTRY_COMMIT]\n                                          [--"
                "partition TABLE=COLUMN]\n                                          [--rows-per-"
                "shard ROWS_PER_SHARD]\n                                          [--max-shard-"
                "bytes MAX_SHARD_BYTES]\n                                          [--scratch-root "
                "SCRATCH_ROOT] [--query QUERY]\n                                          [--"
                "dataset-id DATASET_ID]\n                                          [--catalog-"
                "sha256 CATALOG_SHA256]\n                                          [--partition-"
                "set-sha256 PARTITION_SET_SHA256]\n                                          [--"
                "partition-value PARTITION_VALUE] [--apply]\n                                      "
                "    {archive,list,search,load}\ndata-platform-lab partitioned-data: error: "
                "argument --rows-per-shard: invalid int value: 'x'\n"
            ),
            "storage": [],
        },
        "archive, a rows-per-shard not an integer: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "list, local without a root": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": None,
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "list, local without a root: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "list, a missing local root": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<work>/absent",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "list, a missing local root: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "list, r2 without settings": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "Object storage role curated-read is not usable.; missing: DPL_CURATED_BUCKET, DPL_"
                "CURATED_ENDPOINT, DPL_CURATED_READ_ACCESS_KEY_ID, DPL_CURATED_READ_SECRET_ACCESS_"
                "KEY\n"
            ),
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "list, r2 without settings: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "list, r2 as reader": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0'
                'bf0b1445e61114","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":'
                '56,"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"source_parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","sources":'
                '[{"dataset_id":"example","description":"Reviewed source values","license_name":'
                '"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/4.0/",'
                '"metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [
                        "DPL_CURATED_BUCKET",
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "write": False,
                    "root": None,
                },
                {
                    "role": "curated-read",
                    "root": None,
                    "bucket": None,
                    "endpoint": None,
                    "allow_legacy_credentials": True,
                    "allow_legacy_locations": True,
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
            ],
        },
        "list, r2 as reader: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "list, r2 with explicit location": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0'
                'bf0b1445e61114","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":'
                '56,"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"source_parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","sources":'
                '[{"dataset_id":"example","description":"Reviewed source values","license_name":'
                '"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/4.0/",'
                '"metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "write": False,
                    "root": None,
                },
                {
                    "role": "curated-read",
                    "root": None,
                    "bucket": "example-other",
                    "endpoint": "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
                    "allow_legacy_credentials": True,
                    "allow_legacy_locations": True,
                    "describe": {
                        "role": "curated-read",
                        "provider": "cloudflare-r2",
                        "bucket": "example-other",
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
                            "bucket": "command-line argument",
                            "credentials": "DPL_CURATED_READ_ACCESS_KEY_ID (process environment)",
                            "endpoint": "command-line argument",
                        },
                    },
                },
            ],
        },
        "list, r2 with explicit location: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "load, r2": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e6111'
                '4","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","files":[{"part":0,"path":"<work>/r2-cache/parquet/v1/'
                '377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16.parquet","rows":'
                '1,"sha256":"377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16",'
                '"size_bytes":28,"value":2020},{"part":0,"path":"<work>/r2-cache/parquet/v1/'
                '5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet","rows":'
                '1,"sha256":"5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13",'
                '"size_bytes":28,"value":2021}],"first_year":null,"geographies":[],"geography_'
                'column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"selected_bytes":56,"selected_'
                'rows":2,"selected_values":[2020,2021],"shard_count":2,"size_bytes":56,"source_'
                'inputs":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca'
                '6a0f14ec204f2288734","sources":[{"dataset_id":"example","description":"Reviewed '
                'source values","license_name":"CC BY 4.0","license_url":"https://creativecommons.'
                'org/licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [
                        "DPL_CURATED_BUCKET",
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "write": False,
                    "root": None,
                },
                {
                    "role": "curated-read",
                    "root": None,
                    "bucket": None,
                    "endpoint": None,
                    "allow_legacy_credentials": True,
                    "allow_legacy_locations": True,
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
            ],
        },
        "load, r2: files": {
            "archive": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
                (
                    "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16."
                    "parquet"
                ),
                (
                    "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13."
                    "parquet"
                ),
            ],
        },
        "the default cache": {
            "exit": 0,
            "stdout": '{"datasets":[]}\n',
            "stderr": "",
            "cache roots": [".cache/data-platform-lab/research"],
        },
        "include partitioned: list": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459'
                'c55ef2b466b5e7","columns":[{"name":"geography","type":"VARCHAR","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"areas_total",'
                '"type":"BIGINT","unit":"count"},{"name":"areas_with_pay","type":"BIGINT","unit":'
                '"count"},{"name":"areas_without_pay","type":"BIGINT","unit":"count"},{"name":"min_'
                'area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":'
                '"median_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"max_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit",'
                '"type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.geography_year",'
                '"description":"Unweighted distributions of area-level weekly pay by geography '
                'type; not national pay","first_year":2022,"geographies":["Local Authority '
                'District","Region"],"geography_column":"geography","grain":["geography","pay_'
                'year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970'
                '","postgres_relation":"public.ons_pay_geography_year","registry_repository":'
                '"DiogoRibeiro7/data","rows":5,"size_bytes":2427,"sources":[{"citation":"ONS, '
                'Synthetic gross median weekly pay","dataset_id":"ons-gross-median-weekly-pay",'
                '"license_name":"Open Government Licence v3.0","license_url":"https://www.'
                'nationalarchives.gov.uk/doc/open-government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"reference_date","type":"DATE","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"weekly_pay_'
                'gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":"status_code","type":'
                '"VARCHAR","unit":null},{"name":"previous_year","type":"INTEGER","unit":"calendar_'
                'year"},{"name":"previous_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"yoy_nominal_pct","type":"DOUBLE","unit":"percent_change"},{"name":'
                '"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit","type":'
                '"VARCHAR","unit":null}],"dataset_id":"ons-pay.local_authority_yoy","description":'
                '"Local authority nominal weekly pay and adjacent-year percentage changes","first_'
                'year":2022,"geographies":["A001","B001"],"geography_column":"area_code","grain":'
                '["area_code","pay_year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7'
                'cd0626ac7223192d6d","postgres_relation":"public.ons_pay_local_authority_yoy",'
                '"registry_repository":"DiogoRibeiro7/data","rows":6,"size_bytes":2601,"sources":'
                '[{"citation":"ONS, Synthetic gross median weekly pay","dataset_id":"ons-gross-'
                'median-weekly-pay","license_name":"Open Government Licence v3.0","license_url":'
                '"https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",'
                '"manifest_sha256":"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316db'
                'f","objects":[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-'
                'weekly-pay.csv","sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                '57df90fc"}],"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"geography","type":"VARCHAR","unit":null},{"name":'
                '"reference_date","type":"DATE","unit":null},{"name":"pay_year","type":"INTEGER",'
                '"unit":"calendar_year"},{"name":"weekly_pay_gbp","type":"DOUBLE","unit":"nominal_'
                'gbp_per_week"},{"name":"lci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"uci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"status_code","type":"VARCHAR","unit":null},{"name":"notes","type":'
                '"VARCHAR","unit":null},{"name":"source_sha256","type":"VARCHAR","unit":null},'
                '{"name":"registry_commit","type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.'
                'observations","description":"ONS nominal gross median weekly pay, confidence '
                'intervals and suppression flags","first_year":2022,"geographies":["A001","B001",'
                '"R001"],"geography_column":"area_code","grain":["area_code","reference_date"],'
                '"last_year":2025,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec'
                '","postgres_relation":null,"registry_repository":"DiogoRibeiro7/data","rows":7,'
                '"size_bytes":2658,"sources":[{"citation":"ONS, Synthetic gross median weekly pay",'
                '"dataset_id":"ons-gross-median-weekly-pay","license_name":"Open Government '
                'Licence v3.0","license_url":"https://www.nationalarchives.gov.uk/doc/open-'
                'government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114","columns":'
                '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","dataset_id":'
                '"example.observations","description":"Example annual observations","engine_'
                'version":"v2.0.1","first_year":null,"geographies":[],"geography_column":null,'
                '"grain":["year"],"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f4'
                '20f6082ba0ebd34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,'
                '"model_version":1,"partition_column":"year","partition_set_sha256":'
                '"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62","partition_'
                'values":[2020,2021],"postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":56,"source_'
                'inputs":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca'
                '6a0f14ec204f2288734","sources":[{"dataset_id":"example","description":"Reviewed '
                'source values","license_name":"CC BY 4.0","license_url":"https://creativecommons.'
                'org/licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "include partitioned: search": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0'
                'bf0b1445e61114","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"partition_'
                'column":"year","partition_set_sha256":"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38'
                'f7aac7dfe0c95163fea62","partition_values":[2020,2021],"postgres_relation":null,'
                '"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb"'
                ',"registry_catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7'
                '205cd09081","registry_commit":"0123456789abcdef0123456789abcdef01234567",'
                '"registry_repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":'
                '56,"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"source_parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","sources":'
                '[{"dataset_id":"example","description":"Reviewed source values","license_name":'
                '"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/4.0/",'
                '"metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "include partitioned: search, both": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459'
                'c55ef2b466b5e7","columns":[{"name":"geography","type":"VARCHAR","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"areas_total",'
                '"type":"BIGINT","unit":"count"},{"name":"areas_with_pay","type":"BIGINT","unit":'
                '"count"},{"name":"areas_without_pay","type":"BIGINT","unit":"count"},{"name":"min_'
                'area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":'
                '"median_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"max_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit",'
                '"type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.geography_year",'
                '"description":"Unweighted distributions of area-level weekly pay by geography '
                'type; not national pay","first_year":2022,"geographies":["Local Authority '
                'District","Region"],"geography_column":"geography","grain":["geography","pay_'
                'year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970'
                '","postgres_relation":"public.ons_pay_geography_year","registry_repository":'
                '"DiogoRibeiro7/data","rows":5,"size_bytes":2427,"sources":[{"citation":"ONS, '
                'Synthetic gross median weekly pay","dataset_id":"ons-gross-median-weekly-pay",'
                '"license_name":"Open Government Licence v3.0","license_url":"https://www.'
                'nationalarchives.gov.uk/doc/open-government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"reference_date","type":"DATE","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"weekly_pay_'
                'gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":"status_code","type":'
                '"VARCHAR","unit":null},{"name":"previous_year","type":"INTEGER","unit":"calendar_'
                'year"},{"name":"previous_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"yoy_nominal_pct","type":"DOUBLE","unit":"percent_change"},{"name":'
                '"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit","type":'
                '"VARCHAR","unit":null}],"dataset_id":"ons-pay.local_authority_yoy","description":'
                '"Local authority nominal weekly pay and adjacent-year percentage changes","first_'
                'year":2022,"geographies":["A001","B001"],"geography_column":"area_code","grain":'
                '["area_code","pay_year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7'
                'cd0626ac7223192d6d","postgres_relation":"public.ons_pay_local_authority_yoy",'
                '"registry_repository":"DiogoRibeiro7/data","rows":6,"size_bytes":2601,"sources":'
                '[{"citation":"ONS, Synthetic gross median weekly pay","dataset_id":"ons-gross-'
                'median-weekly-pay","license_name":"Open Government Licence v3.0","license_url":'
                '"https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",'
                '"manifest_sha256":"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316db'
                'f","objects":[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-'
                'weekly-pay.csv","sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                '57df90fc"}],"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"geography","type":"VARCHAR","unit":null},{"name":'
                '"reference_date","type":"DATE","unit":null},{"name":"pay_year","type":"INTEGER",'
                '"unit":"calendar_year"},{"name":"weekly_pay_gbp","type":"DOUBLE","unit":"nominal_'
                'gbp_per_week"},{"name":"lci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"uci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"status_code","type":"VARCHAR","unit":null},{"name":"notes","type":'
                '"VARCHAR","unit":null},{"name":"source_sha256","type":"VARCHAR","unit":null},'
                '{"name":"registry_commit","type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.'
                'observations","description":"ONS nominal gross median weekly pay, confidence '
                'intervals and suppression flags","first_year":2022,"geographies":["A001","B001",'
                '"R001"],"geography_column":"area_code","grain":["area_code","reference_date"],'
                '"last_year":2025,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec'
                '","postgres_relation":null,"registry_repository":"DiogoRibeiro7/data","rows":7,'
                '"size_bytes":2658,"sources":[{"citation":"ONS, Synthetic gross median weekly pay",'
                '"dataset_id":"ons-gross-median-weekly-pay","license_name":"Open Government '
                'Licence v3.0","license_url":"https://www.nationalarchives.gov.uk/doc/open-'
                'government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114","columns":'
                '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","dataset_id":'
                '"example.observations","description":"Example annual observations","engine_'
                'version":"v2.0.1","first_year":null,"geographies":[],"geography_column":null,'
                '"grain":["year"],"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f4'
                '20f6082ba0ebd34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,'
                '"model_version":1,"partition_column":"year","partition_set_sha256":'
                '"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62","partition_'
                'values":[2020,2021],"postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":56,"source_'
                'inputs":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca'
                '6a0f14ec204f2288734","sources":[{"dataset_id":"example","description":"Reviewed '
                'source values","license_name":"CC BY 4.0","license_url":"https://creativecommons.'
                'org/licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "include partitioned: list offline": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459'
                'c55ef2b466b5e7","columns":[{"name":"geography","type":"VARCHAR","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"areas_total",'
                '"type":"BIGINT","unit":"count"},{"name":"areas_with_pay","type":"BIGINT","unit":'
                '"count"},{"name":"areas_without_pay","type":"BIGINT","unit":"count"},{"name":"min_'
                'area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":'
                '"median_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"max_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit",'
                '"type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.geography_year",'
                '"description":"Unweighted distributions of area-level weekly pay by geography '
                'type; not national pay","first_year":2022,"geographies":["Local Authority '
                'District","Region"],"geography_column":"geography","grain":["geography","pay_'
                'year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970'
                '","postgres_relation":"public.ons_pay_geography_year","registry_repository":'
                '"DiogoRibeiro7/data","rows":5,"size_bytes":2427,"sources":[{"citation":"ONS, '
                'Synthetic gross median weekly pay","dataset_id":"ons-gross-median-weekly-pay",'
                '"license_name":"Open Government Licence v3.0","license_url":"https://www.'
                'nationalarchives.gov.uk/doc/open-government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"reference_date","type":"DATE","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"weekly_pay_'
                'gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":"status_code","type":'
                '"VARCHAR","unit":null},{"name":"previous_year","type":"INTEGER","unit":"calendar_'
                'year"},{"name":"previous_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"yoy_nominal_pct","type":"DOUBLE","unit":"percent_change"},{"name":'
                '"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit","type":'
                '"VARCHAR","unit":null}],"dataset_id":"ons-pay.local_authority_yoy","description":'
                '"Local authority nominal weekly pay and adjacent-year percentage changes","first_'
                'year":2022,"geographies":["A001","B001"],"geography_column":"area_code","grain":'
                '["area_code","pay_year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7'
                'cd0626ac7223192d6d","postgres_relation":"public.ons_pay_local_authority_yoy",'
                '"registry_repository":"DiogoRibeiro7/data","rows":6,"size_bytes":2601,"sources":'
                '[{"citation":"ONS, Synthetic gross median weekly pay","dataset_id":"ons-gross-'
                'median-weekly-pay","license_name":"Open Government Licence v3.0","license_url":'
                '"https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",'
                '"manifest_sha256":"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316db'
                'f","objects":[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-'
                'weekly-pay.csv","sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                '57df90fc"}],"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"geography","type":"VARCHAR","unit":null},{"name":'
                '"reference_date","type":"DATE","unit":null},{"name":"pay_year","type":"INTEGER",'
                '"unit":"calendar_year"},{"name":"weekly_pay_gbp","type":"DOUBLE","unit":"nominal_'
                'gbp_per_week"},{"name":"lci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"uci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"status_code","type":"VARCHAR","unit":null},{"name":"notes","type":'
                '"VARCHAR","unit":null},{"name":"source_sha256","type":"VARCHAR","unit":null},'
                '{"name":"registry_commit","type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.'
                'observations","description":"ONS nominal gross median weekly pay, confidence '
                'intervals and suppression flags","first_year":2022,"geographies":["A001","B001",'
                '"R001"],"geography_column":"area_code","grain":["area_code","reference_date"],'
                '"last_year":2025,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec'
                '","postgres_relation":null,"registry_repository":"DiogoRibeiro7/data","rows":7,'
                '"size_bytes":2658,"sources":[{"citation":"ONS, Synthetic gross median weekly pay",'
                '"dataset_id":"ons-gross-median-weekly-pay","license_name":"Open Government '
                'Licence v3.0","license_url":"https://www.nationalarchives.gov.uk/doc/open-'
                'government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114","columns":'
                '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","dataset_id":'
                '"example.observations","description":"Example annual observations","engine_'
                'version":"v2.0.1","first_year":null,"geographies":[],"geography_column":null,'
                '"grain":["year"],"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f4'
                '20f6082ba0ebd34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,'
                '"model_version":1,"partition_column":"year","partition_set_sha256":'
                '"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62","partition_'
                'values":[2020,2021],"postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":56,"source_'
                'inputs":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca'
                '6a0f14ec204f2288734","sources":[{"dataset_id":"example","description":"Reviewed '
                'source values","license_name":"CC BY 4.0","license_url":"https://creativecommons.'
                'org/licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "offline",
                    "archive_root": None,
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "include partitioned: list, without the option": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459'
                'c55ef2b466b5e7","columns":[{"name":"geography","type":"VARCHAR","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"areas_total",'
                '"type":"BIGINT","unit":"count"},{"name":"areas_with_pay","type":"BIGINT","unit":'
                '"count"},{"name":"areas_without_pay","type":"BIGINT","unit":"count"},{"name":"min_'
                'area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":'
                '"median_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"max_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit",'
                '"type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.geography_year",'
                '"description":"Unweighted distributions of area-level weekly pay by geography '
                'type; not national pay","first_year":2022,"geographies":["Local Authority '
                'District","Region"],"geography_column":"geography","grain":["geography","pay_'
                'year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970'
                '","postgres_relation":"public.ons_pay_geography_year","registry_repository":'
                '"DiogoRibeiro7/data","rows":5,"size_bytes":2427,"sources":[{"citation":"ONS, '
                'Synthetic gross median weekly pay","dataset_id":"ons-gross-median-weekly-pay",'
                '"license_name":"Open Government Licence v3.0","license_url":"https://www.'
                'nationalarchives.gov.uk/doc/open-government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"reference_date","type":"DATE","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"weekly_pay_'
                'gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":"status_code","type":'
                '"VARCHAR","unit":null},{"name":"previous_year","type":"INTEGER","unit":"calendar_'
                'year"},{"name":"previous_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"yoy_nominal_pct","type":"DOUBLE","unit":"percent_change"},{"name":'
                '"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit","type":'
                '"VARCHAR","unit":null}],"dataset_id":"ons-pay.local_authority_yoy","description":'
                '"Local authority nominal weekly pay and adjacent-year percentage changes","first_'
                'year":2022,"geographies":["A001","B001"],"geography_column":"area_code","grain":'
                '["area_code","pay_year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7'
                'cd0626ac7223192d6d","postgres_relation":"public.ons_pay_local_authority_yoy",'
                '"registry_repository":"DiogoRibeiro7/data","rows":6,"size_bytes":2601,"sources":'
                '[{"citation":"ONS, Synthetic gross median weekly pay","dataset_id":"ons-gross-'
                'median-weekly-pay","license_name":"Open Government Licence v3.0","license_url":'
                '"https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",'
                '"manifest_sha256":"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316db'
                'f","objects":[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-'
                'weekly-pay.csv","sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                '57df90fc"}],"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"geography","type":"VARCHAR","unit":null},{"name":'
                '"reference_date","type":"DATE","unit":null},{"name":"pay_year","type":"INTEGER",'
                '"unit":"calendar_year"},{"name":"weekly_pay_gbp","type":"DOUBLE","unit":"nominal_'
                'gbp_per_week"},{"name":"lci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"uci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"status_code","type":"VARCHAR","unit":null},{"name":"notes","type":'
                '"VARCHAR","unit":null},{"name":"source_sha256","type":"VARCHAR","unit":null},'
                '{"name":"registry_commit","type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.'
                'observations","description":"ONS nominal gross median weekly pay, confidence '
                'intervals and suppression flags","first_year":2022,"geographies":["A001","B001",'
                '"R001"],"geography_column":"area_code","grain":["area_code","reference_date"],'
                '"last_year":2025,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec'
                '","postgres_relation":null,"registry_repository":"DiogoRibeiro7/data","rows":7,'
                '"size_bytes":2658,"sources":[{"citation":"ONS, Synthetic gross median weekly pay",'
                '"dataset_id":"ons-gross-median-weekly-pay","license_name":"Open Government '
                'Licence v3.0","license_url":"https://www.nationalarchives.gov.uk/doc/open-'
                'government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"}]}\n'
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": False,
                    "root": None,
                }
            ],
        },
        "include partitioned: load": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: research-data [-h] [--backend {offline,local,r2}] [--archive-root ARCHIVE_"
                "ROOT]\n                     [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--"
                "r2-endpoint R2_ENDPOINT]\n                     [--query QUERY] [--include-"
                "partitioned] [--dataset-id DATASET_ID]\n                     [--catalog-sha256 "
                "CATALOG_SHA256] [--parquet-sha256 PARQUET_SHA256]\n                     [--column "
                "COLUMN] [--contract CONTRACT] [--sources SOURCES]\n                     [--"
                "handoff-dir HANDOFF_DIR] [--work-root WORK_ROOT]\n                     [--"
                "prepared-receipt PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256]\n            "
                "         [--registry-commit REGISTRY_COMMIT] [--source-sha256 SOURCE_SHA256]\n    "
                "                 [--curation-manifest-sha256 CURATION_MANIFEST_SHA256] [--recipe "
                "RECIPE]\n                     [--inventory-manifest INVENTORY_MANIFEST]\n         "
                "            [--registry-catalog REGISTRY_CATALOG] [--apply]\n                     "
                "{list,search,archive-generic,load}\nresearch-data: error: --include-partitioned "
                "is only for list or search.\n"
            ),
            "storage": [],
        },
        "include partitioned: archive-generic": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "usage: research-data [-h] [--backend {offline,local,r2}] [--archive-root ARCHIVE_"
                "ROOT]\n                     [--cache-root CACHE_ROOT] [--r2-bucket R2_BUCKET] [--"
                "r2-endpoint R2_ENDPOINT]\n                     [--query QUERY] [--include-"
                "partitioned] [--dataset-id DATASET_ID]\n                     [--catalog-sha256 "
                "CATALOG_SHA256] [--parquet-sha256 PARQUET_SHA256]\n                     [--column "
                "COLUMN] [--contract CONTRACT] [--sources SOURCES]\n                     [--"
                "handoff-dir HANDOFF_DIR] [--work-root WORK_ROOT]\n                     [--"
                "prepared-receipt PREPARED_RECEIPT] [--vintage-sha256 VINTAGE_SHA256]\n            "
                "         [--registry-commit REGISTRY_COMMIT] [--source-sha256 SOURCE_SHA256]\n    "
                "                 [--curation-manifest-sha256 CURATION_MANIFEST_SHA256] [--recipe "
                "RECIPE]\n                     [--inventory-manifest INVENTORY_MANIFEST]\n         "
                "            [--registry-catalog REGISTRY_CATALOG] [--apply]\n                     "
                "{list,search,archive-generic,load}\nresearch-data: error: --include-partitioned "
                "is only for list or search.\n"
            ),
            "storage": [],
        },
        "include partitioned: list, r2 as reader": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459'
                'c55ef2b466b5e7","columns":[{"name":"geography","type":"VARCHAR","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"areas_total",'
                '"type":"BIGINT","unit":"count"},{"name":"areas_with_pay","type":"BIGINT","unit":'
                '"count"},{"name":"areas_without_pay","type":"BIGINT","unit":"count"},{"name":"min_'
                'area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":'
                '"median_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"max_area_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit",'
                '"type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.geography_year",'
                '"description":"Unweighted distributions of area-level weekly pay by geography '
                'type; not national pay","first_year":2022,"geographies":["Local Authority '
                'District","Region"],"geography_column":"geography","grain":["geography","pay_'
                'year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970'
                '","postgres_relation":"public.ons_pay_geography_year","registry_repository":'
                '"DiogoRibeiro7/data","rows":5,"size_bytes":2427,"sources":[{"citation":"ONS, '
                'Synthetic gross median weekly pay","dataset_id":"ons-gross-median-weekly-pay",'
                '"license_name":"Open Government Licence v3.0","license_url":"https://www.'
                'nationalarchives.gov.uk/doc/open-government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"reference_date","type":"DATE","unit":null},'
                '{"name":"pay_year","type":"INTEGER","unit":"calendar_year"},{"name":"weekly_pay_'
                'gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},{"name":"status_code","type":'
                '"VARCHAR","unit":null},{"name":"previous_year","type":"INTEGER","unit":"calendar_'
                'year"},{"name":"previous_weekly_pay_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"yoy_nominal_pct","type":"DOUBLE","unit":"percent_change"},{"name":'
                '"source_sha256","type":"VARCHAR","unit":null},{"name":"registry_commit","type":'
                '"VARCHAR","unit":null}],"dataset_id":"ons-pay.local_authority_yoy","description":'
                '"Local authority nominal weekly pay and adjacent-year percentage changes","first_'
                'year":2022,"geographies":["A001","B001"],"geography_column":"area_code","grain":'
                '["area_code","pay_year"],"last_year":2025,"layer":"gold","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7'
                'cd0626ac7223192d6d","postgres_relation":"public.ons_pay_local_authority_yoy",'
                '"registry_repository":"DiogoRibeiro7/data","rows":6,"size_bytes":2601,"sources":'
                '[{"citation":"ONS, Synthetic gross median weekly pay","dataset_id":"ons-gross-'
                'median-weekly-pay","license_name":"Open Government Licence v3.0","license_url":'
                '"https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/",'
                '"manifest_sha256":"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316db'
                'f","objects":[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-'
                'weekly-pay.csv","sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a9'
                '57df90fc"}],"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7","columns":'
                '[{"name":"area_code","type":"VARCHAR","unit":null},{"name":"area_name","type":'
                '"VARCHAR","unit":null},{"name":"geography","type":"VARCHAR","unit":null},{"name":'
                '"reference_date","type":"DATE","unit":null},{"name":"pay_year","type":"INTEGER",'
                '"unit":"calendar_year"},{"name":"weekly_pay_gbp","type":"DOUBLE","unit":"nominal_'
                'gbp_per_week"},{"name":"lci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_'
                'week"},{"name":"uci_95_gbp","type":"DOUBLE","unit":"nominal_gbp_per_week"},'
                '{"name":"status_code","type":"VARCHAR","unit":null},{"name":"notes","type":'
                '"VARCHAR","unit":null},{"name":"source_sha256","type":"VARCHAR","unit":null},'
                '{"name":"registry_commit","type":"VARCHAR","unit":null}],"dataset_id":"ons-pay.'
                'observations","description":"ONS nominal gross median weekly pay, confidence '
                'intervals and suppression flags","first_year":2022,"geographies":["A001","B001",'
                '"R001"],"geography_column":"area_code","grain":["area_code","reference_date"],'
                '"last_year":2025,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec'
                '","postgres_relation":null,"registry_repository":"DiogoRibeiro7/data","rows":7,'
                '"size_bytes":2658,"sources":[{"citation":"ONS, Synthetic gross median weekly pay",'
                '"dataset_id":"ons-gross-median-weekly-pay","license_name":"Open Government '
                'Licence v3.0","license_url":"https://www.nationalarchives.gov.uk/doc/open-'
                'government-licence/version/3/","manifest_sha256":'
                '"b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf","objects":'
                '[{"path":"datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-pay.csv",'
                '"sha256":"2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90fc"}],'
                '"registry_commit":"dce77fb3c85cd22f59a928729209dc039aabf164","source":'
                '{"publisher":"Office for National Statistics","retrieved_at":"2026-10-31",'
                '"snapshot":"synthetic","url":"https://example.org/ons"}}],"state":"archived_'
                'parquet","vintage_sha256":"a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4'
                'ae79ab12f","year_column":"pay_year"},{"catalog_sha256":'
                '"d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114","columns":'
                '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","dataset_id":'
                '"example.observations","description":"Example annual observations","engine_'
                'version":"v2.0.1","first_year":null,"geographies":[],"geography_column":null,'
                '"grain":["year"],"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f4'
                '20f6082ba0ebd34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,'
                '"model_version":1,"partition_column":"year","partition_set_sha256":'
                '"bf0d2c3c7f3ae51850bfb1c921d703ef9882e2efa38f7aac7dfe0c95163fea62","partition_'
                'values":[2020,2021],"postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"shard_count":2,"size_bytes":56,"source_'
                'inputs":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"source_parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca'
                '6a0f14ec204f2288734","sources":[{"dataset_id":"example","description":"Reviewed '
                'source values","license_name":"CC BY 4.0","license_url":"https://creativecommons.'
                'org/licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_partitioned_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [
                        "DPL_CURATED_BUCKET",
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "write": False,
                    "root": None,
                },
                {
                    "role": "curated-read",
                    "root": None,
                    "bucket": None,
                    "endpoint": None,
                    "allow_legacy_credentials": True,
                    "allow_legacy_locations": True,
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
            ],
        },
        "cache": [
            "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
            "catalog/v3/d3dde7d0c5978d5f5bdbd4c450e25a716e3581471ea3beacd0bf0b1445e61114.json",
            "parquet/v1/377eebcff072d6d3ac16987cf87ff9af40fc2e0545f33bfc4d2eea290dbdee16.parquet",
            "parquet/v1/5b7867cb9b64126489f80d2f618bb67fa5c3697b16fc633e7c8560be7bfdaa13.parquet",
        ],
    },
    "staged": {
        "by year, 2 rows per shard": {
            "manifest keys": ["schema_version", "family", "curation", "tables"],
            "column": "year",
            "boundaries": [
                [2020, 0, 2],
                [2020, 1, 2],
                [2020, 2, 1],
                [2021, 0, 2],
                [2021, 1, 1],
                [2022, 0, 1],
            ],
            "staged shards": [
                "0/shard-0.parquet",
                "0/shard-1.parquet",
                "0/shard-2.parquet",
                "0/shard-3.parquet",
                "0/shard-4.parquet",
                "0/shard-5.parquet",
            ],
            "the curation manifest is kept": True,
        },
        "connections": [
            [
                "<stage by year>/work.duckdb",
                {"memory_limit": "512MB", "threads": 1, "temp_directory": "<stage by year>/spill"},
            ]
        ],
        "statements": [
            ["SET autoinstall_known_extensions = false", None],
            ["DROP TABLE IF EXISTS silver_rows", None],
            ["DROP TABLE IF EXISTS ranked", None],
            [
                "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_parquet(?)",
                ["<work>/months/silver/parquet/<source parquet>.parquet"],
            ],
            ["DESCRIBE silver_rows", None],
            ["SELECT count(*) FROM silver_rows", None],
            [
                (
                    'SELECT count(*) FROM silver_rows WHERE "year" IS NULL OR "month" IS NULL OR '
                    'NOT isfinite("value")'
                ),
                None,
            ],
            [
                (
                    'SELECT count(*) FROM (SELECT "year", "month" FROM silver_rows GROUP BY "year",'
                    ' "month" HAVING count(*) > 1)'
                ),
                None,
            ],
            [
                (
                    'CREATE TEMP TABLE ranked AS SELECT *, row_number() OVER (ORDER BY "year", '
                    '"year", "month") AS "_dpl_ordinal" FROM silver_rows'
                ),
                None,
            ],
            [
                (
                    'SELECT "year", min("_dpl_ordinal"), max("_dpl_ordinal") FROM ranked GROUP BY '
                    '"year" ORDER BY "year" LIMIT 1025'
                ),
                None,
            ],
            [
                (
                    'COPY (SELECT "year", "month", "value" FROM ranked WHERE "_dpl_ordinal" '
                    'BETWEEN 1 AND 2 ORDER BY "_dpl_ordinal") TO ? (FORMAT PARQUET, COMPRESSION '
                    "zstd)"
                ),
                ["<stage by year>/0/shard-0.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage by year>/0/shard-0.parquet"]],
            [
                (
                    'COPY (SELECT "year", "month", "value" FROM ranked WHERE "_dpl_ordinal" '
                    'BETWEEN 3 AND 4 ORDER BY "_dpl_ordinal") TO ? (FORMAT PARQUET, COMPRESSION '
                    "zstd)"
                ),
                ["<stage by year>/0/shard-1.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage by year>/0/shard-1.parquet"]],
            [
                (
                    'COPY (SELECT "year", "month", "value" FROM ranked WHERE "_dpl_ordinal" '
                    'BETWEEN 5 AND 5 ORDER BY "_dpl_ordinal") TO ? (FORMAT PARQUET, COMPRESSION '
                    "zstd)"
                ),
                ["<stage by year>/0/shard-2.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage by year>/0/shard-2.parquet"]],
            [
                (
                    'COPY (SELECT "year", "month", "value" FROM ranked WHERE "_dpl_ordinal" '
                    'BETWEEN 6 AND 7 ORDER BY "_dpl_ordinal") TO ? (FORMAT PARQUET, COMPRESSION '
                    "zstd)"
                ),
                ["<stage by year>/0/shard-3.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage by year>/0/shard-3.parquet"]],
            [
                (
                    'COPY (SELECT "year", "month", "value" FROM ranked WHERE "_dpl_ordinal" '
                    'BETWEEN 8 AND 8 ORDER BY "_dpl_ordinal") TO ? (FORMAT PARQUET, COMPRESSION '
                    "zstd)"
                ),
                ["<stage by year>/0/shard-4.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage by year>/0/shard-4.parquet"]],
            [
                (
                    'COPY (SELECT "year", "month", "value" FROM ranked WHERE "_dpl_ordinal" '
                    'BETWEEN 9 AND 9 ORDER BY "_dpl_ordinal") TO ? (FORMAT PARQUET, COMPRESSION '
                    "zstd)"
                ),
                ["<stage by year>/0/shard-5.parquet"],
            ],
            ["SELECT count(*) FROM read_parquet(?)", ["<stage by year>/0/shard-5.parquet"]],
            [
                'SELECT count(*), min("year"), max("year") FROM read_parquet(?)',
                ["<stage by year>/0/shard-0.parquet"],
            ],
            [
                'SELECT count(*), min("year"), max("year") FROM read_parquet(?)',
                ["<stage by year>/0/shard-1.parquet"],
            ],
            [
                'SELECT count(*), min("year"), max("year") FROM read_parquet(?)',
                ["<stage by year>/0/shard-2.parquet"],
            ],
            [
                'SELECT count(*), min("year"), max("year") FROM read_parquet(?)',
                ["<stage by year>/0/shard-3.parquet"],
            ],
            [
                'SELECT count(*), min("year"), max("year") FROM read_parquet(?)',
                ["<stage by year>/0/shard-4.parquet"],
            ],
            [
                'SELECT count(*), min("year"), max("year") FROM read_parquet(?)',
                ["<stage by year>/0/shard-5.parquet"],
            ],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM read_"
                    "parquet(?))"
                ),
                [
                    [
                        "<stage by year>/0/shard-0.parquet",
                        "<stage by year>/0/shard-1.parquet",
                        "<stage by year>/0/shard-2.parquet",
                        "<stage by year>/0/shard-3.parquet",
                        "<stage by year>/0/shard-4.parquet",
                        "<stage by year>/0/shard-5.parquet",
                    ]
                ],
            ],
            [
                (
                    "SELECT count(*) FROM (SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM "
                    "silver_rows)"
                ),
                [
                    [
                        "<stage by year>/0/shard-0.parquet",
                        "<stage by year>/0/shard-1.parquet",
                        "<stage by year>/0/shard-2.parquet",
                        "<stage by year>/0/shard-3.parquet",
                        "<stage by year>/0/shard-4.parquet",
                        "<stage by year>/0/shard-5.parquet",
                    ]
                ],
            ],
            ["close"],
        ],
        "by year": {
            "manifest keys": ["schema_version", "family", "curation", "tables"],
            "column": "year",
            "boundaries": [[2020, 0, 5], [2021, 0, 3], [2022, 0, 1]],
            "staged shards": ["0/shard-0.parquet", "0/shard-1.parquet", "0/shard-2.parquet"],
            "the curation manifest is kept": True,
        },
        "by month": {
            "manifest keys": ["schema_version", "family", "curation", "tables"],
            "column": "month",
            "boundaries": [[1, 0, 3], [2, 0, 2], [3, 0, 2], [4, 0, 1], [5, 0, 1]],
            "staged shards": [
                "0/shard-0.parquet",
                "0/shard-1.parquet",
                "0/shard-2.parquet",
                "0/shard-3.parquet",
                "0/shard-4.parquet",
            ],
            "the curation manifest is kept": True,
        },
        "one row per shard": {
            "manifest keys": ["schema_version", "family", "curation", "tables"],
            "column": "year",
            "boundaries": [
                [2020, 0, 1],
                [2020, 1, 1],
                [2020, 2, 1],
                [2020, 3, 1],
                [2020, 4, 1],
                [2021, 0, 1],
                [2021, 1, 1],
                [2021, 2, 1],
                [2022, 0, 1],
            ],
            "staged shards": [
                "0/shard-0.parquet",
                "0/shard-1.parquet",
                "0/shard-2.parquet",
                "0/shard-3.parquet",
                "0/shard-4.parquet",
                "0/shard-5.parquet",
                "0/shard-6.parquet",
                "0/shard-7.parquet",
                "0/shard-8.parquet",
            ],
            "the curation manifest is kept": True,
        },
        "rows per shard 0": (
            "raised ResearchDataError: Invalid partition count, value or byte size."
        ),
        "rows per shard 1000001": (
            "raised ResearchDataError: Invalid partition count, value or byte size."
        ),
        "rows per shard True": (
            "raised ResearchDataError: Invalid partition count, value or byte size."
        ),
        "a byte budget of 0": (
            "raised ResearchDataError: Invalid partition count, value or byte size."
        ),
        "a byte budget over the artifact budget": (
            "raised ResearchDataError: Invalid partition count, value or byte size."
        ),
        "a byte budget of 1": (
            "raised ResearchDataError: A single row exceeds the shard byte budget."
        ),
        "no partition column": (
            "raised ResearchDataError: Select exactly one partition column for every table."
        ),
        "another table": (
            "raised ResearchDataError: Select exactly one partition column for every table."
        ),
        "a nullable column": (
            "raised ResearchDataError: Partition column must be a nonnullable integer."
        ),
        "an absent column": (
            "raised ResearchDataError: Partition column must be a nonnullable integer."
        ),
        "a shard budget below the years": (
            "raised ResearchDataError: Partition column has too many distinct values."
        ),
        "a shard budget below the shards": (
            "raised ResearchDataError: Partition batch exceeds its shard budget."
        ),
        "an existing stage directory": "raised FileExistsError",
        "a changed source": (
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin."
        ),
        "bisection to 4 rows": {
            "next part": 5,
            "boundaries": [[2020, 0, 3], [2020, 1, 2], [2020, 2, 4], [2020, 3, 4], [2020, 4, 4]],
            "sizes": [300, 200, 400, 400, 400],
            "paths": [
                "shard-0.parquet",
                "shard-1.parquet",
                "shard-2.parquet",
                "shard-3.parquet",
                "shard-4.parquet",
            ],
            "staged": [
                "shard-0.parquet",
                "shard-1.parquet",
                "shard-2.parquet",
                "shard-3.parquet",
                "shard-4.parquet",
            ],
            "statements": [
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 17 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 3 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 4 rows>/shard-0.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 4 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-1.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 4 rows>/shard-1.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 6 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-2.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 4 rows>/shard-2.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 10 AND 17 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-3.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 10 AND 13 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-3.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 4 rows>/shard-3.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 14 AND 17 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 4 rows>/shard-4.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 4 rows>/shard-4.parquet"]],
            ],
        },
        "bisection to 1 row": {
            "next part": 17,
            "boundaries": [
                [2020, 0, 1],
                [2020, 1, 1],
                [2020, 2, 1],
                [2020, 3, 1],
                [2020, 4, 1],
                [2020, 5, 1],
                [2020, 6, 1],
                [2020, 7, 1],
                [2020, 8, 1],
                [2020, 9, 1],
                [2020, 10, 1],
                [2020, 11, 1],
                [2020, 12, 1],
                [2020, 13, 1],
                [2020, 14, 1],
                [2020, 15, 1],
                [2020, 16, 1],
            ],
            "sizes": [
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
                100,
            ],
            "paths": [
                "shard-0.parquet",
                "shard-1.parquet",
                "shard-2.parquet",
                "shard-3.parquet",
                "shard-4.parquet",
                "shard-5.parquet",
                "shard-6.parquet",
                "shard-7.parquet",
                "shard-8.parquet",
                "shard-9.parquet",
                "shard-10.parquet",
                "shard-11.parquet",
                "shard-12.parquet",
                "shard-13.parquet",
                "shard-14.parquet",
                "shard-15.parquet",
                "shard-16.parquet",
            ],
            "staged": [
                "shard-0.parquet",
                "shard-1.parquet",
                "shard-10.parquet",
                "shard-11.parquet",
                "shard-12.parquet",
                "shard-13.parquet",
                "shard-14.parquet",
                "shard-15.parquet",
                "shard-16.parquet",
                "shard-2.parquet",
                "shard-3.parquet",
                "shard-4.parquet",
                "shard-5.parquet",
                "shard-6.parquet",
                "shard-7.parquet",
                "shard-8.parquet",
                "shard-9.parquet",
            ],
            "statements": [
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 17 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 3 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 2 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 1 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-0.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 2 AND 2 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-1.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-1.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 3 AND 3 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-2.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-2.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 4 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-3.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 4 AND 4 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-3.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-3.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 5 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-4.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-4.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 6 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-5.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 6 AND 7 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-5.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 6 AND 6 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-5.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-5.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 7 AND 7 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-6.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-6.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 8 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-7.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 8 AND 8 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-7.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-7.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 9 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-8.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-8.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 10 AND 17 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-9.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 10 AND 13 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-9.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 10 AND 11 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-9.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 10 AND 10 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-9.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-9.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 11 AND 11 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-10.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-10.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 12 AND 13 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-11.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 12 AND 12 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-11.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-11.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 13 AND 13 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-12.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-12.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 14 AND 17 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-13.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 14 AND 15 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-13.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 14 AND 14 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-13.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-13.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 15 AND 15 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-14.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-14.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 16 AND 17 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-15.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 16 AND 16 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-15.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-15.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 17 AND 17 ORDER "
                        "BY ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect 1 row>/shard-16.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect 1 row>/shard-16.parquet"]],
            ],
        },
        "bisection over the shard budget": {
            "next part": "raised ResearchDataError: Partition batch exceeds its shard budget.",
            "boundaries": [[2020, 0, 3], [2020, 1, 2], [2020, 2, 4]],
            "sizes": [300, 200, 400],
            "paths": ["shard-0.parquet", "shard-1.parquet", "shard-2.parquet"],
            "staged": ["shard-0.parquet", "shard-1.parquet", "shard-2.parquet"],
            "statements": [
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 17 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect budget>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect budget>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect budget>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 3 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect budget>/shard-0.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect budget>/shard-0.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 4 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect budget>/shard-1.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect budget>/shard-1.parquet"]],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 6 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect budget>/shard-2.parquet"],
                ],
                ["SELECT count(*) FROM read_parquet(?)", ["<bisect budget>/shard-2.parquet"]],
            ],
        },
        "bisection below one row": {
            "next part": "raised ResearchDataError: A single row exceeds the shard byte budget.",
            "boundaries": [],
            "sizes": [],
            "paths": [],
            "staged": [],
            "statements": [
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 17 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect below>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 9 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect below>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 5 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect below>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 3 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect below>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 2 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect below>/shard-0.parquet"],
                ],
                [
                    (
                        "COPY (SELECT id, year FROM ranked WHERE ordinal BETWEEN 1 AND 1 ORDER BY "
                        "ordinal) TO ? (FORMAT PARQUET, COMPRESSION zstd)"
                    ),
                    ["<bisect below>/shard-0.parquet"],
                ],
            ],
        },
        "bisection to 4 KiB": {"rows": 512, "every shard fits": True, "values": [2020]},
        "command: plan": {
            "exit": 0,
            "stderr": "",
            "report": {
                "catalog_sha256": "<catalog_sha256>",
                "operation": "archive_plan",
                "tables": [
                    {
                        "catalog_sha256": "<catalog_sha256>",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "month", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                        ],
                        "curation_manifest_sha256": "<curation manifest>",
                        "dataset_id": "example.observations",
                        "description": "Example annual observations",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": ["year", "month"],
                        "inventory_sha256": (
                            "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "partition_column": "year",
                        "partition_set_sha256": "<partition_set_sha256>",
                        "partition_values": [2020, 2021, 2022],
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45"
                        ),
                        "registry_catalog_sha256": (
                            "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                        ),
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 9,
                        "shard_count": 6,
                        "size_bytes": "<size_bytes>",
                        "source_inputs": [
                            {
                                "dataset_id": "example",
                                "path": "<path>",
                                "sha256": "<sha256>",
                                "size_bytes": "<size_bytes>",
                            }
                        ],
                        "source_parquet_sha256": "<source_parquet_sha256>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "description": "Reviewed source values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/"
                                    "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                    "metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example",
                                        "path": "<path>",
                                        "sha256": "<sha256>",
                                        "size_bytes": "<size_bytes>",
                                    }
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2021",
                                    "url": "https://example.org/source",
                                },
                                "title": "Example annual observations",
                            }
                        ],
                        "state": "archived_partitioned_parquet",
                        "vintage_sha256": "<vintage_sha256>",
                        "year_column": None,
                    }
                ],
                "writes": False,
            },
            "storage": [],
            "temporary directories": [{"dir": "<scratch>"}],
            "scratch": [],
        },
        "command: plan, r2": {
            "exit": 0,
            "stderr": "",
            "report": {
                "catalog_sha256": "<catalog_sha256>",
                "operation": "archive_plan",
                "tables": [
                    {
                        "catalog_sha256": "<catalog_sha256>",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "month", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                        ],
                        "curation_manifest_sha256": "<curation manifest>",
                        "dataset_id": "example.observations",
                        "description": "Example annual observations",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": ["year", "month"],
                        "inventory_sha256": (
                            "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "partition_column": "year",
                        "partition_set_sha256": "<partition_set_sha256>",
                        "partition_values": [2020, 2021, 2022],
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45"
                        ),
                        "registry_catalog_sha256": (
                            "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                        ),
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 9,
                        "shard_count": 6,
                        "size_bytes": "<size_bytes>",
                        "source_inputs": [
                            {
                                "dataset_id": "example",
                                "path": "<path>",
                                "sha256": "<sha256>",
                                "size_bytes": "<size_bytes>",
                            }
                        ],
                        "source_parquet_sha256": "<source_parquet_sha256>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "description": "Reviewed source values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/"
                                    "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                    "metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example",
                                        "path": "<path>",
                                        "sha256": "<sha256>",
                                        "size_bytes": "<size_bytes>",
                                    }
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2021",
                                    "url": "https://example.org/source",
                                },
                                "title": "Example annual observations",
                            }
                        ],
                        "state": "archived_partitioned_parquet",
                        "vintage_sha256": "<vintage_sha256>",
                        "year_column": None,
                    }
                ],
                "writes": False,
            },
            "storage": [],
            "temporary directories": [{"dir": "<scratch>"}],
            "scratch": [],
        },
        "command: plan, 1 row per shard": {
            "exit": 0,
            "stderr": "",
            "report": {
                "catalog_sha256": "<catalog_sha256>",
                "operation": "archive_plan",
                "tables": [
                    {
                        "catalog_sha256": "<catalog_sha256>",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "month", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                        ],
                        "curation_manifest_sha256": "<curation manifest>",
                        "dataset_id": "example.observations",
                        "description": "Example annual observations",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": ["year", "month"],
                        "inventory_sha256": (
                            "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "partition_column": "year",
                        "partition_set_sha256": "<partition_set_sha256>",
                        "partition_values": [2020, 2021, 2022],
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45"
                        ),
                        "registry_catalog_sha256": (
                            "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                        ),
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 9,
                        "shard_count": 9,
                        "size_bytes": "<size_bytes>",
                        "source_inputs": [
                            {
                                "dataset_id": "example",
                                "path": "<path>",
                                "sha256": "<sha256>",
                                "size_bytes": "<size_bytes>",
                            }
                        ],
                        "source_parquet_sha256": "<source_parquet_sha256>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "description": "Reviewed source values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/"
                                    "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                    "metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example",
                                        "path": "<path>",
                                        "sha256": "<sha256>",
                                        "size_bytes": "<size_bytes>",
                                    }
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2021",
                                    "url": "https://example.org/source",
                                },
                                "title": "Example annual observations",
                            }
                        ],
                        "state": "archived_partitioned_parquet",
                        "vintage_sha256": "<vintage_sha256>",
                        "year_column": None,
                    }
                ],
                "writes": False,
            },
            "storage": [],
            "temporary directories": [{"dir": "None"}],
            "scratch": [],
        },
        "command: publish": {
            "exit": 0,
            "stderr": "",
            "report": {
                "catalog_sha256": "<catalog_sha256>",
                "catalogue_published": True,
                "shards_published": 6,
                "shards_reused": 0,
                "tables": [
                    {
                        "catalog_sha256": "<catalog_sha256>",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "month", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                        ],
                        "curation_manifest_sha256": "<curation manifest>",
                        "dataset_id": "example.observations",
                        "description": "Example annual observations",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": ["year", "month"],
                        "inventory_sha256": (
                            "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "partition_column": "year",
                        "partition_set_sha256": "<partition_set_sha256>",
                        "partition_values": [2020, 2021, 2022],
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45"
                        ),
                        "registry_catalog_sha256": (
                            "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                        ),
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 9,
                        "shard_count": 6,
                        "size_bytes": "<size_bytes>",
                        "source_inputs": [
                            {
                                "dataset_id": "example",
                                "path": "<path>",
                                "sha256": "<sha256>",
                                "size_bytes": "<size_bytes>",
                            }
                        ],
                        "source_parquet_sha256": "<source_parquet_sha256>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "description": "Reviewed source values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/"
                                    "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                    "metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example",
                                        "path": "<path>",
                                        "sha256": "<sha256>",
                                        "size_bytes": "<size_bytes>",
                                    }
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2021",
                                    "url": "https://example.org/source",
                                },
                                "title": "Example annual observations",
                            }
                        ],
                        "state": "archived_partitioned_parquet",
                        "vintage_sha256": "<vintage_sha256>",
                        "year_column": None,
                    }
                ],
            },
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": True,
                    "root": None,
                }
            ],
            "temporary directories": [{"dir": "None"}],
            "scratch": [],
        },
        "command: publish again": {
            "exit": 0,
            "stderr": "",
            "report": {
                "catalog_sha256": "<catalog_sha256>",
                "catalogue_published": False,
                "shards_published": 0,
                "shards_reused": 6,
                "tables": [
                    {
                        "catalog_sha256": "<catalog_sha256>",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "month", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                        ],
                        "curation_manifest_sha256": "<curation manifest>",
                        "dataset_id": "example.observations",
                        "description": "Example annual observations",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": ["year", "month"],
                        "inventory_sha256": (
                            "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "partition_column": "year",
                        "partition_set_sha256": "<partition_set_sha256>",
                        "partition_values": [2020, 2021, 2022],
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45"
                        ),
                        "registry_catalog_sha256": (
                            "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                        ),
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 9,
                        "shard_count": 6,
                        "size_bytes": "<size_bytes>",
                        "source_inputs": [
                            {
                                "dataset_id": "example",
                                "path": "<path>",
                                "sha256": "<sha256>",
                                "size_bytes": "<size_bytes>",
                            }
                        ],
                        "source_parquet_sha256": "<source_parquet_sha256>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "description": "Reviewed source values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/"
                                    "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                    "metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example",
                                        "path": "<path>",
                                        "sha256": "<sha256>",
                                        "size_bytes": "<size_bytes>",
                                    }
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2021",
                                    "url": "https://example.org/source",
                                },
                                "title": "Example annual observations",
                            }
                        ],
                        "state": "archived_partitioned_parquet",
                        "vintage_sha256": "<vintage_sha256>",
                        "year_column": None,
                    }
                ],
            },
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": True,
                    "root": None,
                }
            ],
            "temporary directories": [{"dir": "None"}],
            "scratch": [],
        },
        "command: publish, r2 as reader": {
            "exit": 2,
            "stderr": (
                "Object storage role curated-publish is not usable.; missing: DPL_CURATED_ACCESS_"
                "KEY_ID, DPL_CURATED_SECRET_ACCESS_KEY\n"
            ),
            "report": None,
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [
                        "DPL_CURATED_BUCKET",
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_READ_ACCESS_KEY_ID",
                        "DPL_CURATED_READ_SECRET_ACCESS_KEY",
                    ],
                    "write": True,
                    "root": None,
                }
            ],
            "temporary directories": [{"dir": "None"}],
            "scratch": [],
        },
        "command: publish, r2": {
            "exit": 0,
            "stderr": "",
            "report": {
                "catalog_sha256": "<catalog_sha256>",
                "catalogue_published": True,
                "shards_published": 6,
                "shards_reused": 0,
                "tables": [
                    {
                        "catalog_sha256": "<catalog_sha256>",
                        "columns": [
                            {"name": "year", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "month", "nullable": False, "type": "INTEGER", "unit": None},
                            {"name": "value", "nullable": True, "type": "DOUBLE", "unit": None},
                        ],
                        "curation_manifest_sha256": "<curation manifest>",
                        "dataset_id": "example.observations",
                        "description": "Example annual observations",
                        "engine_version": "v2.0.1",
                        "first_year": None,
                        "geographies": [],
                        "geography_column": None,
                        "grain": ["year", "month"],
                        "inventory_sha256": (
                            "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3"
                        ),
                        "last_year": None,
                        "layer": "silver",
                        "model_sql_sha256": None,
                        "model_version": 1,
                        "partition_column": "year",
                        "partition_set_sha256": "<partition_set_sha256>",
                        "partition_values": [2020, 2021, 2022],
                        "postgres_relation": None,
                        "recipe_sha256": (
                            "14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45"
                        ),
                        "registry_catalog_sha256": (
                            "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"
                        ),
                        "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                        "registry_repository": "DiogoRibeiro7/data",
                        "rows": 9,
                        "shard_count": 6,
                        "size_bytes": "<size_bytes>",
                        "source_inputs": [
                            {
                                "dataset_id": "example",
                                "path": "<path>",
                                "sha256": "<sha256>",
                                "size_bytes": "<size_bytes>",
                            }
                        ],
                        "source_parquet_sha256": "<source_parquet_sha256>",
                        "sources": [
                            {
                                "dataset_id": "example",
                                "description": "Reviewed source values",
                                "license_name": "CC BY 4.0",
                                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                                "metadata_url": (
                                    "https://github.com/DiogoRibeiro7/data/blob/"
                                    "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                    "metadata.yaml"
                                ),
                                "objects": [
                                    {
                                        "dataset_id": "example",
                                        "path": "<path>",
                                        "sha256": "<sha256>",
                                        "size_bytes": "<size_bytes>",
                                    }
                                ],
                                "redistribution": "allowed",
                                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                                "source": {
                                    "publisher": "Example publisher",
                                    "snapshot": "2021",
                                    "url": "https://example.org/source",
                                },
                                "title": "Example annual observations",
                            }
                        ],
                        "state": "archived_partitioned_parquet",
                        "vintage_sha256": "<vintage_sha256>",
                        "year_column": None,
                    }
                ],
            },
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [
                        "DPL_CURATED_ACCESS_KEY_ID",
                        "DPL_CURATED_BUCKET",
                        "DPL_CURATED_ENDPOINT",
                        "DPL_CURATED_SECRET_ACCESS_KEY",
                    ],
                    "write": True,
                    "root": None,
                },
                {
                    "role": "curated-publish",
                    "root": None,
                    "bucket": None,
                    "endpoint": None,
                    "allow_legacy_credentials": True,
                    "allow_legacy_locations": True,
                    "describe": {
                        "role": "curated-publish",
                        "provider": "cloudflare-r2",
                        "bucket": "example-bucket",
                        "key_prefix": "research/curated",
                        "endpoint": "https://***.r2.cloudflarestorage.com",
                        "writes": True,
                        "credential_names": [
                            "DPL_CURATED_ACCESS_KEY_ID",
                            "DPL_CURATED_SECRET_ACCESS_KEY",
                        ],
                        "least_privilege": True,
                        "legacy_settings": [],
                        "sources": {
                            "bucket": "DPL_CURATED_BUCKET (process environment)",
                            "credentials": "DPL_CURATED_ACCESS_KEY_ID (process environment)",
                            "endpoint": "DPL_CURATED_ENDPOINT (process environment)",
                        },
                    },
                },
            ],
            "temporary directories": [{"dir": "None"}],
            "scratch": [],
        },
        "command: plan, a byte budget of 1": {
            "exit": 1,
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "report": None,
            "storage": [],
            "temporary directories": [{"dir": "None"}],
            "scratch": [],
        },
        "command: plan, a nullable column": {
            "exit": 1,
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "report": None,
            "storage": [],
            "temporary directories": [{"dir": "None"}],
            "scratch": [],
        },
        "command: plan, a missing scratch root": {
            "exit": 1,
            "stderr": (
                "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
            ),
            "report": None,
            "storage": [],
            "temporary directories": [{"dir": "<work>/absent"}],
            "scratch": [],
        },
        "with DuckDB 2.0.1": {
            "by year": {
                "manifest": (
                    '{"curation":{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82'
                    'a5891e7205cd09081","engine_version":"v2.0.1","family":"generic-silver",'
                    '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd'
                    '34c3e3","recipe_sha256":"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa55'
                    '2bb34830d45","registry":{"commit":"0123456789abcdef0123456789abcdef01234567",'
                    '"repository":"DiogoRibeiro7/data"},"schema_version":2,"sources":[{"dataset_'
                    'id":"example","description":"Reviewed source values","license_name":"CC BY 4.'
                    '0","license_url":"https://creativecommons.org/licenses/by/4.0/","metadata_'
                    'url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"tables":[{"artifact":"parquet/'
                    'c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"month",'
                    '"nullable":false,"type":"INTEGER"},{"name":"value","nullable":true,"type":'
                    '"DOUBLE"}],"dataset_id":"example.observations","format":"csv","grain":["year",'
                    '"month"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6","rows":9,'
                    '"size_bytes":538,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8b'
                    'd43ba1801e646ac043","size_bytes":26}]}],"vintage_sha256":'
                    '"a3e56a7b3d3d4b2d5fa8c05722034f0a26f3bc0a3f90aa16c762251787723ad9"},"family":'
                    '"partitioned-silver","schema_version":3,"tables":[{"column":"year","dataset_'
                    'id":"example.observations","partition_set_sha256":'
                    '"be043f330ea7d4723683579f90f54eae1f4997952bb3287223d75adfc11dcef7","shards":'
                    '[{"part":0,"rows":2,"sha256":"0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc71538'
                    '5c86000cfb55bb5d","size_bytes":474,"value":2020},{"part":1,"rows":2,"sha256":'
                    '"aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb81758027","size_'
                    'bytes":481,"value":2020},{"part":2,"rows":1,"sha256":'
                    '"585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a100269","size_'
                    'bytes":465,"value":2020},{"part":0,"rows":2,"sha256":'
                    '"5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a70","size_'
                    'bytes":474,"value":2021},{"part":1,"rows":1,"sha256":'
                    '"2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e1","size_'
                    'bytes":465,"value":2021},{"part":0,"rows":1,"sha256":'
                    '"6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece696","size_'
                    'bytes":465,"value":2022}]}]}\n'
                ),
                "catalog_sha256": (
                    "b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341d"
                ),
                "shards": [
                    {
                        "value": 2020,
                        "part": 0,
                        "rows": 2,
                        "sha256": (
                            "0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5d"
                        ),
                        "size_bytes": 474,
                    },
                    {
                        "value": 2020,
                        "part": 1,
                        "rows": 2,
                        "sha256": (
                            "aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb81758027"
                        ),
                        "size_bytes": 481,
                    },
                    {
                        "value": 2020,
                        "part": 2,
                        "rows": 1,
                        "sha256": (
                            "585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a100269"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2021,
                        "part": 0,
                        "rows": 2,
                        "sha256": (
                            "5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a70"
                        ),
                        "size_bytes": 474,
                    },
                    {
                        "value": 2021,
                        "part": 1,
                        "rows": 1,
                        "sha256": (
                            "2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e1"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2022,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece696"
                        ),
                        "size_bytes": 465,
                    },
                ],
                "staged": [
                    "0/shard-0.parquet",
                    "0/shard-1.parquet",
                    "0/shard-2.parquet",
                    "0/shard-3.parquet",
                    "0/shard-4.parquet",
                    "0/shard-5.parquet",
                    "work.duckdb",
                ],
            },
            "by year, default": {
                "manifest": (
                    '{"curation":{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82'
                    'a5891e7205cd09081","engine_version":"v2.0.1","family":"generic-silver",'
                    '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd'
                    '34c3e3","recipe_sha256":"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa55'
                    '2bb34830d45","registry":{"commit":"0123456789abcdef0123456789abcdef01234567",'
                    '"repository":"DiogoRibeiro7/data"},"schema_version":2,"sources":[{"dataset_'
                    'id":"example","description":"Reviewed source values","license_name":"CC BY 4.'
                    '0","license_url":"https://creativecommons.org/licenses/by/4.0/","metadata_'
                    'url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"tables":[{"artifact":"parquet/'
                    'c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"month",'
                    '"nullable":false,"type":"INTEGER"},{"name":"value","nullable":true,"type":'
                    '"DOUBLE"}],"dataset_id":"example.observations","format":"csv","grain":["year",'
                    '"month"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6","rows":9,'
                    '"size_bytes":538,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8b'
                    'd43ba1801e646ac043","size_bytes":26}]}],"vintage_sha256":'
                    '"a3e56a7b3d3d4b2d5fa8c05722034f0a26f3bc0a3f90aa16c762251787723ad9"},"family":'
                    '"partitioned-silver","schema_version":3,"tables":[{"column":"year","dataset_'
                    'id":"example.observations","partition_set_sha256":'
                    '"dcf064b4933ee692a01b44db9d1a4acba10a015e4023d3e1f0440a6149ee7fca","shards":'
                    '[{"part":0,"rows":5,"sha256":"f4badd0bd0a719b0429311b0e483e0e1572224356abbd737'
                    '04151eb5bcaac45b","size_bytes":585,"value":2020},{"part":0,"rows":3,"sha256":'
                    '"a327c8ec2936c0c939fdf0092428855a49c41dc144e8966f7d55216869a1f20f","size_'
                    'bytes":491,"value":2021},{"part":0,"rows":1,"sha256":'
                    '"6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece696","size_'
                    'bytes":465,"value":2022}]}]}\n'
                ),
                "catalog_sha256": (
                    "4d4a9de4e81e30fd39c611c5971d9c44196df75272daa694d6a6c4e315824c84"
                ),
                "shards": [
                    {
                        "value": 2020,
                        "part": 0,
                        "rows": 5,
                        "sha256": (
                            "f4badd0bd0a719b0429311b0e483e0e1572224356abbd73704151eb5bcaac45b"
                        ),
                        "size_bytes": 585,
                    },
                    {
                        "value": 2021,
                        "part": 0,
                        "rows": 3,
                        "sha256": (
                            "a327c8ec2936c0c939fdf0092428855a49c41dc144e8966f7d55216869a1f20f"
                        ),
                        "size_bytes": 491,
                    },
                    {
                        "value": 2022,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece696"
                        ),
                        "size_bytes": 465,
                    },
                ],
                "staged": [
                    "0/shard-0.parquet",
                    "0/shard-1.parquet",
                    "0/shard-2.parquet",
                    "work.duckdb",
                ],
            },
            "by month": {
                "manifest": (
                    '{"curation":{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82'
                    'a5891e7205cd09081","engine_version":"v2.0.1","family":"generic-silver",'
                    '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd'
                    '34c3e3","recipe_sha256":"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa55'
                    '2bb34830d45","registry":{"commit":"0123456789abcdef0123456789abcdef01234567",'
                    '"repository":"DiogoRibeiro7/data"},"schema_version":2,"sources":[{"dataset_'
                    'id":"example","description":"Reviewed source values","license_name":"CC BY 4.'
                    '0","license_url":"https://creativecommons.org/licenses/by/4.0/","metadata_'
                    'url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"tables":[{"artifact":"parquet/'
                    'c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"month",'
                    '"nullable":false,"type":"INTEGER"},{"name":"value","nullable":true,"type":'
                    '"DOUBLE"}],"dataset_id":"example.observations","format":"csv","grain":["year",'
                    '"month"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6","rows":9,'
                    '"size_bytes":538,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8b'
                    'd43ba1801e646ac043","size_bytes":26}]}],"vintage_sha256":'
                    '"a3e56a7b3d3d4b2d5fa8c05722034f0a26f3bc0a3f90aa16c762251787723ad9"},"family":'
                    '"partitioned-silver","schema_version":3,"tables":[{"column":"month","dataset_'
                    'id":"example.observations","partition_set_sha256":'
                    '"570698b57956a11dfd30ee598bb4df622da35fd54b6d6cc8fbd90b346385ecce","shards":'
                    '[{"part":0,"rows":3,"sha256":"4dd7243f8db6876db85c8bb9b978530d18e96a1f3f54843c'
                    'c34a82dc46b5a198","size_bytes":487,"value":1},{"part":0,"rows":2,"sha256":'
                    '"ba9c58ceddf0e6d8a56988e8f3899ad71d799d7008aacd4d588f033e13581a88","size_'
                    'bytes":423,"value":2},{"part":0,"rows":2,"sha256":'
                    '"b549d5a5491da9750d3020d12065e0bb5b513b15937eb23749af4ebe2c89b307","size_'
                    'bytes":481,"value":3},{"part":0,"rows":1,"sha256":'
                    '"85a8ee7a756ccdb2092c34850d396c3ed25c530b772a43a50cc1afda918e3d7f","size_'
                    'bytes":465,"value":4},{"part":0,"rows":1,"sha256":'
                    '"585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a100269","size_'
                    'bytes":465,"value":5}]}]}\n'
                ),
                "catalog_sha256": (
                    "31d3566fabc9b129d27349769ad756353d604a3843786778723016813173440e"
                ),
                "shards": [
                    {
                        "value": 1,
                        "part": 0,
                        "rows": 3,
                        "sha256": (
                            "4dd7243f8db6876db85c8bb9b978530d18e96a1f3f54843cc34a82dc46b5a198"
                        ),
                        "size_bytes": 487,
                    },
                    {
                        "value": 2,
                        "part": 0,
                        "rows": 2,
                        "sha256": (
                            "ba9c58ceddf0e6d8a56988e8f3899ad71d799d7008aacd4d588f033e13581a88"
                        ),
                        "size_bytes": 423,
                    },
                    {
                        "value": 3,
                        "part": 0,
                        "rows": 2,
                        "sha256": (
                            "b549d5a5491da9750d3020d12065e0bb5b513b15937eb23749af4ebe2c89b307"
                        ),
                        "size_bytes": 481,
                    },
                    {
                        "value": 4,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "85a8ee7a756ccdb2092c34850d396c3ed25c530b772a43a50cc1afda918e3d7f"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 5,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a100269"
                        ),
                        "size_bytes": 465,
                    },
                ],
                "staged": [
                    "0/shard-0.parquet",
                    "0/shard-1.parquet",
                    "0/shard-2.parquet",
                    "0/shard-3.parquet",
                    "0/shard-4.parquet",
                    "work.duckdb",
                ],
            },
            "one row": {
                "manifest": (
                    '{"curation":{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82'
                    'a5891e7205cd09081","engine_version":"v2.0.1","family":"generic-silver",'
                    '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd'
                    '34c3e3","recipe_sha256":"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa55'
                    '2bb34830d45","registry":{"commit":"0123456789abcdef0123456789abcdef01234567",'
                    '"repository":"DiogoRibeiro7/data"},"schema_version":2,"sources":[{"dataset_'
                    'id":"example","description":"Reviewed source values","license_name":"CC BY 4.'
                    '0","license_url":"https://creativecommons.org/licenses/by/4.0/","metadata_'
                    'url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"tables":[{"artifact":"parquet/'
                    'c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6.parquet",'
                    '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"month",'
                    '"nullable":false,"type":"INTEGER"},{"name":"value","nullable":true,"type":'
                    '"DOUBLE"}],"dataset_id":"example.observations","format":"csv","grain":["year",'
                    '"month"],"layer":"silver","model_version":1,"parquet_sha256":'
                    '"c3d6f2f25aa4023db43bfd67621658ca65f08fba9834c0ace9af29ed8bcbdde6","rows":9,'
                    '"size_bytes":538,"sources":[{"dataset_id":"example","path":"datasets/example/'
                    'raw/observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8b'
                    'd43ba1801e646ac043","size_bytes":26}]}],"vintage_sha256":'
                    '"a3e56a7b3d3d4b2d5fa8c05722034f0a26f3bc0a3f90aa16c762251787723ad9"},"family":'
                    '"partitioned-silver","schema_version":3,"tables":[{"column":"year","dataset_'
                    'id":"example.observations","partition_set_sha256":'
                    '"1c7bff525ff03506cdaf435494a07d114c5a54a8fa9a2443a5033bc4652eeb42","shards":'
                    '[{"part":0,"rows":1,"sha256":"04f01b39b1b217b1535ee44133fe00c7a866a72df1a6caf1'
                    '6a2232029845d58f","size_bytes":465,"value":2020},{"part":1,"rows":1,"sha256":'
                    '"80cc86121661e6d21a0253c73c493ca44679cd4359bd72cc7303ed0dd12f738d","size_'
                    'bytes":415,"value":2020},{"part":2,"rows":1,"sha256":'
                    '"6ebffdcf1bfa5978a5f442bb8070a6e9a72cb96289692fa205249f06842ec553","size_'
                    'bytes":465,"value":2020},{"part":3,"rows":1,"sha256":'
                    '"85a8ee7a756ccdb2092c34850d396c3ed25c530b772a43a50cc1afda918e3d7f","size_'
                    'bytes":465,"value":2020},{"part":4,"rows":1,"sha256":'
                    '"585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a100269","size_'
                    'bytes":465,"value":2020},{"part":0,"rows":1,"sha256":'
                    '"1e7c967fd0eac81beaf9e81cae0243f4174dbca2506b3a4078d78ce3ecf4639f","size_'
                    'bytes":465,"value":2021},{"part":1,"rows":1,"sha256":'
                    '"6856fec636080b175c5a220f7baae14daad776403d05df59e3712f2936575c0d","size_'
                    'bytes":415,"value":2021},{"part":2,"rows":1,"sha256":'
                    '"2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e1","size_'
                    'bytes":465,"value":2021},{"part":0,"rows":1,"sha256":'
                    '"6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece696","size_'
                    'bytes":465,"value":2022}]}]}\n'
                ),
                "catalog_sha256": (
                    "9240f60ce4def7896505fe076e924b66f144d3c22f2a486fe7b5a1cf8ccb5e28"
                ),
                "shards": [
                    {
                        "value": 2020,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "04f01b39b1b217b1535ee44133fe00c7a866a72df1a6caf16a2232029845d58f"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2020,
                        "part": 1,
                        "rows": 1,
                        "sha256": (
                            "80cc86121661e6d21a0253c73c493ca44679cd4359bd72cc7303ed0dd12f738d"
                        ),
                        "size_bytes": 415,
                    },
                    {
                        "value": 2020,
                        "part": 2,
                        "rows": 1,
                        "sha256": (
                            "6ebffdcf1bfa5978a5f442bb8070a6e9a72cb96289692fa205249f06842ec553"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2020,
                        "part": 3,
                        "rows": 1,
                        "sha256": (
                            "85a8ee7a756ccdb2092c34850d396c3ed25c530b772a43a50cc1afda918e3d7f"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2020,
                        "part": 4,
                        "rows": 1,
                        "sha256": (
                            "585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a100269"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2021,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "1e7c967fd0eac81beaf9e81cae0243f4174dbca2506b3a4078d78ce3ecf4639f"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2021,
                        "part": 1,
                        "rows": 1,
                        "sha256": (
                            "6856fec636080b175c5a220f7baae14daad776403d05df59e3712f2936575c0d"
                        ),
                        "size_bytes": 415,
                    },
                    {
                        "value": 2021,
                        "part": 2,
                        "rows": 1,
                        "sha256": (
                            "2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e1"
                        ),
                        "size_bytes": 465,
                    },
                    {
                        "value": 2022,
                        "part": 0,
                        "rows": 1,
                        "sha256": (
                            "6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece696"
                        ),
                        "size_bytes": 465,
                    },
                ],
                "staged": [
                    "0/shard-0.parquet",
                    "0/shard-1.parquet",
                    "0/shard-2.parquet",
                    "0/shard-3.parquet",
                    "0/shard-4.parquet",
                    "0/shard-5.parquet",
                    "0/shard-6.parquet",
                    "0/shard-7.parquet",
                    "0/shard-8.parquet",
                    "work.duckdb",
                ],
            },
            "bisection to 4 KiB": {
                "next part": 8,
                "shards": [
                    {
                        "value": 2020,
                        "part": 0,
                        "rows": 64,
                        "sha256": (
                            "cecc5b39cc86c46156554a04876bb97d16b936d8f6a1f3cf5fe6542ee30c608d"
                        ),
                        "size_bytes": 3150,
                    },
                    {
                        "value": 2020,
                        "part": 1,
                        "rows": 64,
                        "sha256": (
                            "2470446d476bdf4b329d048e2f65e1b52d98523a96c5cd82e2d752d132e6a7d1"
                        ),
                        "size_bytes": 3158,
                    },
                    {
                        "value": 2020,
                        "part": 2,
                        "rows": 64,
                        "sha256": (
                            "deff0dfb5623b022f7a0009e1a9c7e17e0f4dc25050df7849e0f5b09f53b66dc"
                        ),
                        "size_bytes": 3171,
                    },
                    {
                        "value": 2020,
                        "part": 3,
                        "rows": 64,
                        "sha256": (
                            "fe0829ec019d3b7a2cc30e08908ea20b03a1851740104b4148a514a49d85da17"
                        ),
                        "size_bytes": 3172,
                    },
                    {
                        "value": 2020,
                        "part": 4,
                        "rows": 64,
                        "sha256": (
                            "fc892aab082cb02c0af3f7fab7ade8ae97d3bb8f3fe1db76c5eec17636b1b11c"
                        ),
                        "size_bytes": 3161,
                    },
                    {
                        "value": 2020,
                        "part": 5,
                        "rows": 64,
                        "sha256": (
                            "2e5bf731db4ebf6bb8f8ac4bc29d71de57992dd98ca026908408594289738289"
                        ),
                        "size_bytes": 3185,
                    },
                    {
                        "value": 2020,
                        "part": 6,
                        "rows": 64,
                        "sha256": (
                            "f4d0845706bc1ba37cb95f5d88e5dd8c37a29d81163730aa492b7ba49a3bf320"
                        ),
                        "size_bytes": 3182,
                    },
                    {
                        "value": 2020,
                        "part": 7,
                        "rows": 64,
                        "sha256": (
                            "8f2cbd0d3807a732b3e97afed2189d5a34f87e790c6200a9305918c6ded56228"
                        ),
                        "size_bytes": 3195,
                    },
                ],
                "paths": [
                    "shard-0.parquet",
                    "shard-1.parquet",
                    "shard-2.parquet",
                    "shard-3.parquet",
                    "shard-4.parquet",
                    "shard-5.parquet",
                    "shard-6.parquet",
                    "shard-7.parquet",
                ],
            },
            "command: plan": {
                "stdout": (
                    '{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598a'
                    'c341d","operation":"archive_plan","tables":[{"catalog_sha256":'
                    '"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341d","columns":'
                    '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":'
                    '"month","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                    '"<curation manifest>","dataset_id":"example.observations","description":'
                    '"Example annual observations","engine_version":"v2.0.1","first_year":null,'
                    '"geographies":[],"geography_column":null,"grain":["year","month"],"inventory_'
                    'sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3",'
                    '"last_year":null,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                    '"partition_column":"year","partition_set_sha256":'
                    '"be043f330ea7d4723683579f90f54eae1f4997952bb3287223d75adfc11dcef7","partition_'
                    'values":[2020,2021,2022],"postgres_relation":null,"recipe_sha256":'
                    '"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45","registry_'
                    'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09'
                    '081","registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                    'repository":"DiogoRibeiro7/data","rows":9,"shard_count":6,"size_bytes":2824,'
                    '"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                    'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43b'
                    'a1801e646ac043","size_bytes":26}],"source_parquet_sha256":"<source parquet>",'
                    '"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                    '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                    'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.'
                    'csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac04'
                    '3","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"state":"archived_partitioned_parquet",'
                    '"vintage_sha256":"<curation manifest>","year_column":null}],"writes":false}\n'
                ),
                "archive": "<absent>",
                "remote": "<absent>",
            },
            "command: plan, r2": {
                "stdout": (
                    '{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598a'
                    'c341d","operation":"archive_plan","tables":[{"catalog_sha256":'
                    '"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341d","columns":'
                    '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":'
                    '"month","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                    '"<curation manifest>","dataset_id":"example.observations","description":'
                    '"Example annual observations","engine_version":"v2.0.1","first_year":null,'
                    '"geographies":[],"geography_column":null,"grain":["year","month"],"inventory_'
                    'sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3",'
                    '"last_year":null,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                    '"partition_column":"year","partition_set_sha256":'
                    '"be043f330ea7d4723683579f90f54eae1f4997952bb3287223d75adfc11dcef7","partition_'
                    'values":[2020,2021,2022],"postgres_relation":null,"recipe_sha256":'
                    '"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45","registry_'
                    'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09'
                    '081","registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                    'repository":"DiogoRibeiro7/data","rows":9,"shard_count":6,"size_bytes":2824,'
                    '"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                    'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43b'
                    'a1801e646ac043","size_bytes":26}],"source_parquet_sha256":"<source parquet>",'
                    '"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                    '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                    'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.'
                    'csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac04'
                    '3","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"state":"archived_partitioned_parquet",'
                    '"vintage_sha256":"<curation manifest>","year_column":null}],"writes":false}\n'
                ),
                "archive": "<absent>",
                "remote": "<absent>",
            },
            "command: plan, 1 row per shard": {
                "stdout": (
                    '{"catalog_sha256":"9240f60ce4def7896505fe076e924b66f144d3c22f2a486fe7b5a1cf8cc'
                    'b5e28","operation":"archive_plan","tables":[{"catalog_sha256":'
                    '"9240f60ce4def7896505fe076e924b66f144d3c22f2a486fe7b5a1cf8ccb5e28","columns":'
                    '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":'
                    '"month","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                    '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                    '"<curation manifest>","dataset_id":"example.observations","description":'
                    '"Example annual observations","engine_version":"v2.0.1","first_year":null,'
                    '"geographies":[],"geography_column":null,"grain":["year","month"],"inventory_'
                    'sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3",'
                    '"last_year":null,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                    '"partition_column":"year","partition_set_sha256":'
                    '"1c7bff525ff03506cdaf435494a07d114c5a54a8fa9a2443a5033bc4652eeb42","partition_'
                    'values":[2020,2021,2022],"postgres_relation":null,"recipe_sha256":'
                    '"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45","registry_'
                    'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09'
                    '081","registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                    'repository":"DiogoRibeiro7/data","rows":9,"shard_count":9,"size_bytes":4085,'
                    '"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                    'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43b'
                    'a1801e646ac043","size_bytes":26}],"source_parquet_sha256":"<source parquet>",'
                    '"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                    '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                    'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.'
                    'csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac04'
                    '3","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"state":"archived_partitioned_parquet",'
                    '"vintage_sha256":"<curation manifest>","year_column":null}],"writes":false}\n'
                ),
                "archive": "<absent>",
                "remote": "<absent>",
            },
            "command: publish": {
                "stdout": (
                    '{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598a'
                    'c341d","catalogue_published":true,"shards_published":6,"shards_reused":0,'
                    '"tables":[{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d'
                    '5a9ef9598ac341d","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                    '"unit":null},{"name":"month","nullable":false,"type":"INTEGER","unit":null},'
                    '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_'
                    'manifest_sha256":"<curation manifest>","dataset_id":"example.observations",'
                    '"description":"Example annual observations","engine_version":"v2.0.1","first_'
                    'year":null,"geographies":[],"geography_column":null,"grain":["year","month"],'
                    '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd'
                    '34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,"model_'
                    'version":1,"partition_column":"year","partition_set_sha256":'
                    '"be043f330ea7d4723683579f90f54eae1f4997952bb3287223d75adfc11dcef7","partition_'
                    'values":[2020,2021,2022],"postgres_relation":null,"recipe_sha256":'
                    '"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45","registry_'
                    'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09'
                    '081","registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                    'repository":"DiogoRibeiro7/data","rows":9,"shard_count":6,"size_bytes":2824,'
                    '"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                    'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43b'
                    'a1801e646ac043","size_bytes":26}],"source_parquet_sha256":"<source parquet>",'
                    '"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                    '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                    'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.'
                    'csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac04'
                    '3","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"state":"archived_partitioned_parquet",'
                    '"vintage_sha256":"<curation manifest>","year_column":null}]}\n'
                ),
                "archive": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
                "remote": "<absent>",
            },
            "command: publish again": {
                "stdout": (
                    '{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598a'
                    'c341d","catalogue_published":false,"shards_published":0,"shards_reused":6,'
                    '"tables":[{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d'
                    '5a9ef9598ac341d","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                    '"unit":null},{"name":"month","nullable":false,"type":"INTEGER","unit":null},'
                    '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_'
                    'manifest_sha256":"<curation manifest>","dataset_id":"example.observations",'
                    '"description":"Example annual observations","engine_version":"v2.0.1","first_'
                    'year":null,"geographies":[],"geography_column":null,"grain":["year","month"],'
                    '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd'
                    '34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,"model_'
                    'version":1,"partition_column":"year","partition_set_sha256":'
                    '"be043f330ea7d4723683579f90f54eae1f4997952bb3287223d75adfc11dcef7","partition_'
                    'values":[2020,2021,2022],"postgres_relation":null,"recipe_sha256":'
                    '"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45","registry_'
                    'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09'
                    '081","registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                    'repository":"DiogoRibeiro7/data","rows":9,"shard_count":6,"size_bytes":2824,'
                    '"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                    'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43b'
                    'a1801e646ac043","size_bytes":26}],"source_parquet_sha256":"<source parquet>",'
                    '"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                    '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                    'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.'
                    'csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac04'
                    '3","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"state":"archived_partitioned_parquet",'
                    '"vintage_sha256":"<curation manifest>","year_column":null}]}\n'
                ),
                "archive": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
                "remote": "<absent>",
            },
            "command: publish, r2 as reader": {
                "stdout": "",
                "archive": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
                "remote": "<absent>",
            },
            "command: publish, r2": {
                "stdout": (
                    '{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598a'
                    'c341d","catalogue_published":true,"shards_published":6,"shards_reused":0,'
                    '"tables":[{"catalog_sha256":"b0958130031579ebca1f5d016765b1d2097365e709eda3a4d'
                    '5a9ef9598ac341d","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                    '"unit":null},{"name":"month","nullable":false,"type":"INTEGER","unit":null},'
                    '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_'
                    'manifest_sha256":"<curation manifest>","dataset_id":"example.observations",'
                    '"description":"Example annual observations","engine_version":"v2.0.1","first_'
                    'year":null,"geographies":[],"geography_column":null,"grain":["year","month"],'
                    '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd'
                    '34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,"model_'
                    'version":1,"partition_column":"year","partition_set_sha256":'
                    '"be043f330ea7d4723683579f90f54eae1f4997952bb3287223d75adfc11dcef7","partition_'
                    'values":[2020,2021,2022],"postgres_relation":null,"recipe_sha256":'
                    '"14c1bf02cbc9c91f0ec14209ad32e8ad49ebf392fa593ad57aa552bb34830d45","registry_'
                    'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09'
                    '081","registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                    'repository":"DiogoRibeiro7/data","rows":9,"shard_count":6,"size_bytes":2824,'
                    '"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                    'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43b'
                    'a1801e646ac043","size_bytes":26}],"source_parquet_sha256":"<source parquet>",'
                    '"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                    '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/'
                    'licenses/by/4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                    '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                    '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.'
                    'csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac04'
                    '3","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                    '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                    'publisher","snapshot":"2021","url":"https://example.org/source"},"title":'
                    '"Example annual observations"}],"state":"archived_partitioned_parquet",'
                    '"vintage_sha256":"<curation manifest>","year_column":null}]}\n'
                ),
                "archive": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
                "remote": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
            },
            "command: plan, a byte budget of 1": {
                "stdout": "",
                "archive": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
                "remote": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
            },
            "command: plan, a nullable column": {
                "stdout": "",
                "archive": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
                "remote": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
            },
            "command: plan, a missing scratch root": {
                "stdout": "",
                "archive": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
                "remote": [
                    (
                        "catalog/v3/b0958130031579ebca1f5d016765b1d2097365e709eda3a4d5a9ef9598ac341"
                        "d.json"
                    ),
                    (
                        "parquet/v1/0230723f540e75d1a64ef1dcb6789d73a14f7a3f6dc715385c86000cfb55bb5"
                        "d.parquet"
                    ),
                    (
                        "parquet/v1/2c9dbef1f1b50823fc1a2a87d782b2212cb737167f8528b1262cdf40ba4080e"
                        "1.parquet"
                    ),
                    (
                        "parquet/v1/585babc79dc31de12c53ed61e5b2a66896c2ec2204e6a6e885a28a9d8a10026"
                        "9.parquet"
                    ),
                    (
                        "parquet/v1/5f3f7dd1d5a4dfcfb57e35e39045936b2d2e13a0237e4c00180ddd12519a9a7"
                        "0.parquet"
                    ),
                    (
                        "parquet/v1/6cc7cc4e15ae591940594cb222f224e17a9dc96f2329695cab18196ed9ece69"
                        "6.parquet"
                    ),
                    (
                        "parquet/v1/aec795449bafdb93957718944d15dc16d3175dae695786ee935859bb8175802"
                        "7.parquet"
                    ),
                ],
            },
        },
    },
}

SUBJECT = SimpleNamespace(
    generic=generic,
    cli=cli,
    catalogue=catalogue,
    registry=registry,
    curation=curation,
    inventory=inventory,
    mirror=mirror,
    partitioned=partitioned,
    partitioned_cli=partitioned_cli,
    LocalBlobStore=LocalBlobStore,
    fixtures=FIXTURES,
)
SCENARIOS = scenarios()
NEEDS_DUCKDB = frozenset({"staged"})
"""The groups that read or write Parquet, and so run DuckDB."""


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
    # Dictionary equality ignores order; report keys and listings must also keep it.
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
