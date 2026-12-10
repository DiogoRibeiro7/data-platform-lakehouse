"""Byte-equality of the generic v2 research archive and its command with data-platform-lab.

A generic Silver batch is archived as a schema version 2 catalogue manifest: the curation receipt
with ``schema_version`` 2, the receipt's own SHA-256 as ``vintage_sha256`` and the attribution of
every source from the registry catalogue. The manifest's canonical bytes and their SHA-256 (the
catalogue's identity), the binding of ``vintage_sha256`` to the receipt's original bytes
(``_receipt_bytes``), the pinned metadata URLs (``_metadata_url``), the validation of every field
and its messages, the metadata ``describe()`` reports, the objects publication writes, and the
archive command's JSON output, exit statuses and messages must not change when the lab starts
importing these modules from here: published catalogues and their readers depend on them. Every
expected value below was computed by running the scenario code in this file against the lab's
own modules at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``, with DataExcept
1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and
frozen here.

Most groups archive a batch whose one Parquet table is the committed
``tests/fixtures/curation/observations.parquet``, so their values do not depend on the DuckDB
version that reads it. The ``curated`` group first curates a batch with DuckDB, as the lab's
tests do: the values that depend on the bytes DuckDB writes are kept under its ``PARQUET`` key and
compared only under DuckDB 2.0.1, the version of the lock and of the lab. ``--include-partitioned``
needs the partitioned archive and is frozen with it. All inputs are neutral examples, the storage
settings are fake values and no settings file is read.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import sys
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from dataclasses import fields, replace
from functools import partial
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_lakehouse.archive import catalogue, cli, generic, registry
from data_platform_lakehouse.curation import generic as curation
from data_platform_lakehouse.raw import inventory, mirror

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
REPOSITORY = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"


# Scenario code. It was run against the lab's research/generic_archive.py and research/cli.py,
# with the lab's research/catalog.py, research/registry.py, research/inventory.py, research/raw.py,
# curation/generic.py and storage package, at SOURCE_COMMIT to compute FROZEN, and the tests
# below run it, unchanged, against this package's modules. ``subject`` names the modules under
# test, the local store and the fixture directory; ``work`` is an empty directory. Paths are shown
# by labels (<work>, <archive>, <cache>, ...). Every command runs with an explicit environment, an
# empty table of registered operations and ``sys.argv[0]`` set to PROGRAM, so its usage reads the
# same under any launcher; storage selection is recorded by stand-ins that call the real code.

COMMIT = "0123456789abcdef" * 2 + "01234567"
"""A registry commit: 40 lowercase hexadecimal digits."""
PARQUET = "with DuckDB 2.0.1"
"""The key of the results that depend on the bytes DuckDB writes: Parquet and what hashes it."""
COMMAND_ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0"}
"""argparse wraps its usage to the terminal's width, and Python 3.14 colours it on terminals."""
PROGRAM = "research-data"
DATASET = "example.observations"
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
    kind: str = "INTEGER",
    rows: int = 2,
    payload: bytes | None = None,
    recipe: Callable[[dict[str, Any]], None] | None = None,
    receipt: Callable[[dict[str, Any]], None] | None = None,
    registry_catalogue: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """A generic curation output and its trusted inputs, as curation writes them.

    The table is ``tests/fixtures/curation/observations.parquet`` (``year`` INTEGER, ``value``
    DOUBLE; 2020 1.5 and 2021 NULL), written under its SHA-256 (or ``payload`` there instead);
    the receipt is the one curation writes for it, with the engine version DuckDB 2.0.1 reports.
    ``recipe`` and ``receipt`` change the documents before they are written.
    """
    work.mkdir(parents=True, exist_ok=True)
    root = work / "silver"
    parquet = (subject.fixtures / "curation" / "observations.parquet").read_bytes()
    digest = _sha(parquet)
    (root / "parquet").mkdir(parents=True)
    (root / "parquet" / f"{digest}.parquet").write_bytes(parquet if payload is None else payload)
    inventory_path = work / "inventory.json"
    inventory_path.write_bytes(_inventory_manifest([(SOURCE, RAW)]))
    catalogue_path = work / "catalog.json"
    catalogue_path.write_bytes(_canonical(registry_catalogue or _registry_catalogue()))
    model = {
        "dataset_id": DATASET,
        "sources": [SOURCE],
        "format": "csv",
        "columns": _columns(kind),
        "grain": ["year"],
    }
    recipe_value: dict[str, Any] = {"schema_version": 1, "tables": [model]}
    if recipe is not None:
        recipe(recipe_value)
    recipe_path = work / "recipe.json"
    recipe_path.write_bytes(json.dumps(recipe_value).encode())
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
                "columns": _columns(kind),
                "grain": ["year"],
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
    if receipt is not None:
        receipt(value)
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
    """The keyword arguments of ``prepare_generic_manifest`` and ``from_generic``."""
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
    """The archive command's arguments that select ``batch``."""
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


def _definition(entry: Any) -> list[Any]:
    return [getattr(entry.definition, field.name) for field in fields(entry.definition)]


def _entry(entry: Any) -> dict[str, Any]:
    """A table entry's ``describe()`` and the fields it is built from."""
    return {
        "describe": entry.describe(),
        "definition": _definition(entry),
        "fields": {
            field.name: getattr(entry, field.name)
            for field in fields(entry)
            if field.name not in {"definition", "generic_details"}
        },
    }


def constants(subject: Any, work: Path) -> dict[str, Any]:
    """The module constants, both encodings, the parser registration and the command's tables."""
    generic, cli = subject.generic, subject.cli
    receipt = {"tables": [{"b": None, "a": 1.5}], "schema_version": 1, "title": "Café"}
    return {
        "repository": generic._REPOSITORY,
        "reserved": sorted(generic._RESERVED),
        "source_id": generic._SOURCE_ID.pattern,
        "types": sorted(generic._TYPES),
        # The added format is covered by the new XLSX round-trip tests.
        "formats": sorted(
            generic._FORMATS
            - {"xlsx-flat", "ameco-zip", "ec-oil-bulletin-prices", "ec-oil-bulletin-rates"}
        ),
        "receipt_fields": sorted(generic._RECEIPT_FIELDS),
        "table_fields": sorted(generic._TABLE_FIELDS),
        "metadata_url": [
            generic._metadata_url(COMMIT, "example"),
            generic._metadata_url("f" * 40, "house-techno-origins-and-earnings-2026-12-01"),
        ],
        "receipt_bytes": generic._receipt_bytes(receipt).decode("utf-8"),
        "receipt_bytes is the curation encoding": generic._receipt_bytes(receipt)
        == _compact(receipt),
        "defaults": {
            "parse_generic_manifest": generic.parse_generic_manifest.__kwdefaults__,
            "prepare_generic_manifest": generic.prepare_generic_manifest.__kwdefaults__,
        },
        "registered version 2 parser": subject.catalogue._manifest_parser(2)
        is generic.parse_generic_manifest,
        "register again": _outcome(generic.register),
        "another version 2 parser": _outcome(
            lambda: subject.catalogue.register_manifest_parser(2, lambda value, identity: ())
        ),
        "command": {
            "all": cli.__all__,
            "built_in": cli._BUILT_IN,
            "curated_prefix": cli.CURATED_PREFIX,
            "description": cli.__doc__,
            "main defaults": cli.main.__kwdefaults__,
        },
    }


def prepared(subject: Any, work: Path) -> dict[str, Any]:
    """The v2 manifest of the fixture batch, its identity, binding, entries and candidates."""
    labels = _Labels()
    labels.path(work, "<work>")
    batch = _batch(subject, work)
    manifest, plan = subject.generic.prepare_generic_manifest(**_selection(batch))
    raw = subject.catalogue.canonical(manifest)
    identity = _sha(raw)
    entries = subject.generic.parse_generic_manifest(manifest, identity)
    again, candidates = subject.generic.from_generic(**_selection(batch))
    original = {**{key: manifest[key] for key in RECEIPT_FIELDS}, "schema_version": 1}
    receipt = (batch["root"] / "manifests" / f"{batch['identity']}.json").read_bytes()
    return {
        "curation manifest": batch["identity"],
        "recipe_sha256": plan.recipe_sha256,
        "plan": [table.dataset_id for table in plan.tables],
        "manifest keys": list(manifest),
        "manifest": raw.decode("utf-8"),
        "catalog_sha256": identity,
        "checks": {
            "the manifest is canonical": raw == _canonical(manifest),
            "vintage_sha256 names the curation manifest": manifest["vintage_sha256"]
            == batch["identity"],
            "the receipt's original bytes hash to vintage_sha256": _sha(_compact(original))
            == manifest["vintage_sha256"],
            "_receipt_bytes gives the receipt's original bytes": subject.generic._receipt_bytes(
                original
            )
            == receipt,
            "every metadata URL is pinned to the registry commit": all(
                source["metadata_url"]
                == subject.generic._metadata_url(COMMIT, source["dataset_id"])
                for source in manifest["sources"]
            ),
            "from_generic returns the same manifest": again == manifest,
        },
        "entries": [_entry(entry) for entry in entries],
        "dispatched": [
            entry.describe() for entry in subject.catalogue.parse_manifest(raw, identity)
        ],
        "candidates": labels.shown(
            [[candidate.metadata, str(candidate.path)] for candidate in candidates]
        ),
    }


def published(subject: Any, work: Path) -> dict[str, Any]:
    """Publication beside the v1 fixture catalogue, discovery, an exact pin and the cache."""
    labels = _Labels()
    archive, cache = work / "archive", work / "cache"
    labels.path(archive, "<archive>")
    labels.path(cache, "<cache>")
    labels.path(work, "<work>")
    store = subject.LocalBlobStore(archive)
    legacy = subject.fixtures / "archive_v1"
    (legacy_catalogue,) = (legacy / "catalog" / "v1").glob("*.json")
    legacy_manifest = json.loads(legacy_catalogue.read_bytes())
    legacy_candidates = tuple(
        subject.catalogue.Candidate(
            table, legacy / "parquet" / "v1" / f"{table['parquet_sha256']}.parquet"
        )
        for table in legacy_manifest["tables"]
    )
    legacy_report = subject.catalogue.publish_catalogue(store, legacy_manifest, legacy_candidates)
    manifest, candidates = subject.generic.from_generic(**_selection(_batch(subject, work)))
    first = subject.catalogue.publish_catalogue(store, manifest, candidates)
    written = _listing(archive)
    again = subject.catalogue.publish_catalogue(store, manifest, candidates)
    catalog = subject.catalogue.DataCatalog(cache, store=store)
    listed = catalog.list()
    (entry,) = catalog.search(DATASET)
    pin = entry.pin(("year",))
    resolved = catalog.load(pin)
    offline = subject.catalogue.DataCatalog(cache)
    offline_load = offline.load(pin).describe()
    cached = _listing(cache)
    invalid = replace(pin, columns=("missing",))
    with_missing_column = _outcome(lambda: offline.load(invalid))
    resolved.path.write_bytes(b"corrupt")
    shown: dict[str, Any] = labels.shown(
        {
            "v1 publication": legacy_report,
            "publication": first,
            "written": written,
            "replay": again,
            "after replay": _listing(archive),
            "listed": [
                [item.definition.dataset_id, item.catalog_sha256, item.vintage_sha256]
                for item in listed
            ],
            "searches": {
                query: [item.definition.dataset_id for item in catalog.search(query)]
                for query in ("example", "CC BY", "year value", "weekly pay", "absent")
            },
            "describe": entry.describe(),
            "pin": [pin.dataset_id, pin.catalog_sha256, pin.parquet_sha256, pin.columns],
            "load": resolved.describe(),
            "offline load": offline_load,
            "cache": cached,
            "missing column": with_missing_column,
            "corrupt cache": _outcome(lambda: catalog.load(pin)),
            "corrupt cache offline": _outcome(lambda: offline.load(pin)),
        }
    )
    return shown


def _rebound(value: dict[str, Any]) -> dict[str, Any]:
    """``value`` with ``vintage_sha256`` bound again to its receipt fields."""
    receipt = {key: value[key] for key in RECEIPT_FIELDS if key in value}
    return {**value, "vintage_sha256": _sha(_compact({**receipt, "schema_version": 1}))}


def _table(value: dict[str, Any]) -> dict[str, Any]:
    table: dict[str, Any] = value["tables"][0]
    return table


def _column(value: dict[str, Any]) -> dict[str, Any]:
    column: dict[str, Any] = _table(value)["columns"][0]
    return column


def _input(value: dict[str, Any]) -> dict[str, Any]:
    source: dict[str, Any] = _table(value)["sources"][0]
    return source


def _second_table(value: dict[str, Any], **changes: Any) -> None:
    value["tables"].append({**json.loads(json.dumps(_table(value))), **changes})


def _second_input(value: dict[str, Any], **changes: Any) -> None:
    _table(value)["sources"].append({**_input(value), **changes})


def _attribution(value: dict[str, Any]) -> dict[str, Any]:
    source: dict[str, Any] = value["sources"][0]
    return source


VARIANTS: list[tuple[str, bool, Callable[[dict[str, Any]], Any]]] = [
    # (name, bind the receipt again, change) for parse_generic_manifest.
    ("unchanged", False, lambda value: None),
    ("an extra envelope field", False, lambda value: value.update(extra=1)),
    ("no sources", False, lambda value: value.pop("sources")),
    ("no vintage", False, lambda value: value.pop("vintage_sha256")),
    ("schema version 1", False, lambda value: value.update(schema_version=1)),
    ("schema version 3", False, lambda value: value.update(schema_version=3)),
    ("schema version True", False, lambda value: value.update(schema_version=True)),
    ("schema version 2.0", False, lambda value: value.update(schema_version=2.0)),
    ("schema version '2'", False, lambda value: value.update(schema_version="2")),
    ("another family", False, lambda value: value.update(family="generic-gold")),
    ("registry not a mapping", False, lambda value: value.update(registry=[])),
    ("registry with a branch", False, lambda value: value["registry"].update(branch="main")),
    (
        "another repository",
        False,
        lambda value: value["registry"].update(repository="example/data"),
    ),
    ("a short commit", False, lambda value: value["registry"].update(commit=COMMIT[:39])),
    ("an uppercase commit", False, lambda value: value["registry"].update(commit=COMMIT.upper())),
    ("a commit that is not text", False, lambda value: value["registry"].update(commit=1)),
    ("a changed vintage", False, lambda value: value.update(vintage_sha256="f" * 64)),
    ("vintage latest", False, lambda value: value.update(vintage_sha256="latest")),
    ("a changed receipt", False, lambda value: value.update(engine_version="v9")),
    ("inventory hash latest", True, lambda value: value.update(inventory_sha256="latest")),
    ("catalogue hash uppercase", True, lambda value: value.update(catalog_sha256="A" * 64)),
    ("recipe hash short", True, lambda value: value.update(recipe_sha256="a" * 63)),
    ("empty engine", True, lambda value: value.update(engine_version=" ")),
    ("engine not text", True, lambda value: value.update(engine_version=2)),
    ("engine of 16384 characters", True, lambda value: value.update(engine_version="v" * 16384)),
    ("engine of 16385 characters", True, lambda value: value.update(engine_version="v" * 16385)),
    ("sources empty", False, lambda value: value.update(sources=[])),
    ("sources not a list", False, lambda value: value.update(sources={})),
    ("a source not a mapping", False, lambda value: value.update(sources=["example"])),
    ("a source dataset ID", False, lambda value: _attribution(value).update(dataset_id="Ex")),
    (
        "a source commit",
        False,
        lambda value: _attribution(value).update(registry_commit="f" * 40),
    ),
    (
        "a metadata URL",
        False,
        lambda value: _attribution(value).update(
            metadata_url=_attribution(value)["metadata_url"].replace("/blob/", "/tree/")
        ),
    ),
    ("redistribution denied", False, lambda value: _attribution(value).update(redistribution="")),
    (
        "a duplicated source",
        False,
        lambda value: value["sources"].append(dict(_attribution(value))),
    ),
    ("an empty title", False, lambda value: _attribution(value).update(title="")),
    ("no description", False, lambda value: _attribution(value).pop("description")),
    ("a licence URL", False, lambda value: _attribution(value).update(license_url=None)),
    ("no provider", False, lambda value: _attribution(value).update(source="Example")),
    ("no snapshot", False, lambda value: _attribution(value)["source"].pop("snapshot")),
    (
        "an unreferenced source",
        False,
        lambda value: value["sources"].append(
            {
                **_attribution(value),
                "dataset_id": "other",
                "metadata_url": _attribution(value)["metadata_url"].replace(
                    "/datasets/example/", "/datasets/other/"
                ),
            }
        ),
    ),
    ("tables empty", True, lambda value: value.update(tables=[])),
    ("a table field", True, lambda value: _table(value).update(notes="x")),
    ("no rows", True, lambda value: _table(value).pop("rows")),
    ("a dataset ID", True, lambda value: _table(value).update(dataset_id="Example.observations")),
    ("no namespace", True, lambda value: _table(value).update(dataset_id="observations")),
    ("gdp-resilience", True, lambda value: _table(value).update(dataset_id="gdp-resilience.x")),
    ("ons-pay", True, lambda value: _table(value).update(dataset_id="ons-pay.observations")),
    ("a duplicated table", True, lambda value: _second_table(value)),
    ("layer gold", True, lambda value: _table(value).update(layer="gold")),
    ("model version True", True, lambda value: _table(value).update(model_version=True)),
    ("model version 2", True, lambda value: _table(value).update(model_version=2)),
    ("format xlsx", True, lambda value: _table(value).update(format="xlsx")),
    ("format not text", True, lambda value: _table(value).update(format=1)),
    ("format jsonstat", True, lambda value: _table(value).update(format="jsonstat")),
    ("columns empty", True, lambda value: _table(value).update(columns=[])),
    ("a column unit", True, lambda value: _column(value).update(unit="year")),
    ("a column name", True, lambda value: _column(value).update(name="1year")),
    (
        "a column twice",
        True,
        lambda value: _table(value)["columns"].append(
            {"name": "YEAR", "type": "BIGINT", "nullable": False}
        ),
    ),
    ("a column type", True, lambda value: _column(value).update(type="TEXT")),
    ("nullable 0", True, lambda value: _column(value).update(nullable=0)),
    ("grain empty", True, lambda value: _table(value).update(grain=[])),
    ("grain text", True, lambda value: _table(value).update(grain="year")),
    ("grain number", True, lambda value: _table(value).update(grain=[1])),
    ("grain twice", True, lambda value: _table(value).update(grain=["year", "year"])),
    ("grain nullable", True, lambda value: _table(value).update(grain=["value"])),
    ("grain unknown", True, lambda value: _table(value).update(grain=["missing"])),
    ("parquet hash latest", True, lambda value: _table(value).update(parquet_sha256="latest")),
    ("another artifact", True, lambda value: _table(value).update(artifact="parquet/x.parquet")),
    (
        "a v1 artifact key",
        True,
        lambda value: _table(value).update(
            artifact=f"parquet/v1/{_table(value)['parquet_sha256']}.parquet"
        ),
    ),
    ("no table sources", True, lambda value: _table(value).update(sources=[])),
    (
        "a path in another dataset",
        True,
        lambda value: _input(value).update(path="datasets/other/raw/x.csv"),
    ),
    (
        "a path with ..",
        True,
        lambda value: _input(value).update(path="datasets/example/raw/../x.csv"),
    ),
    (
        "a path with an empty part",
        True,
        lambda value: _input(value).update(path="datasets/example//x.csv"),
    ),
    (
        "a path with a backslash",
        True,
        lambda value: _input(value).update(path="datasets/example/raw\\x.csv"),
    ),
    (
        "a path with a control character",
        True,
        lambda value: _input(value).update(path="datasets/example/raw/x\x7f.csv"),
    ),
    ("a path twice", True, lambda value: _second_input(value)),
    ("an input field", True, lambda value: _input(value).update(key="sha256/x")),
    ("an input hash", True, lambda value: _input(value).update(sha256="f" * 63)),
    ("an input size", True, lambda value: _input(value).update(size_bytes=-1)),
    ("an input size True", True, lambda value: _input(value).update(size_bytes=True)),
    ("an input dataset", True, lambda value: _input(value).update(dataset_id="Example")),
    (
        "an unattributed input",
        True,
        lambda value: _second_input(value, dataset_id="other", path="datasets/other/raw/x.csv"),
    ),
    (
        "conflicting pins",
        True,
        lambda value: _second_table(
            value,
            dataset_id="example.copy",
            sources=[{**_input(value), "sha256": "f" * 64}],
        ),
    ),
    (
        "the same pins in two tables",
        True,
        lambda value: _second_table(value, dataset_id="example.aaa"),
    ),
    ("rows 0", True, lambda value: _table(value).update(rows=0)),
    ("rows True", True, lambda value: _table(value).update(rows=True)),
    ("size 0", True, lambda value: _table(value).update(size_bytes=0)),
    ("size 64 MiB", True, lambda value: _table(value).update(size_bytes=64 * 1024 * 1024)),
    ("size over 64 MiB", True, lambda value: _table(value).update(size_bytes=64 * 1024 * 1024 + 1)),
]


def _parsed(subject: Any, value: dict[str, Any], identity: str) -> list[str]:
    return [
        entry.definition.dataset_id
        for entry in subject.generic.parse_generic_manifest(value, identity)
    ]


def manifests(subject: Any, work: Path) -> dict[str, Any]:
    """``parse_generic_manifest`` on variants of the fixture manifest, and its dispatch."""
    manifest, _ = subject.generic.prepare_generic_manifest(**_selection(_batch(subject, work)))
    results: dict[str, Any] = {}
    for name, rebind, change in VARIANTS:
        value = json.loads(json.dumps(manifest))
        change(value)
        if rebind:
            value = _rebound(value)
        identity = _sha(_canonical(value))
        results[name] = _outcome(partial(_parsed, subject, value, identity))
    raw = subject.catalogue.canonical(manifest)
    identity = _sha(raw)
    parse = subject.generic.parse_generic_manifest
    results["a budget of the table's size"] = _outcome(
        lambda: len(parse(manifest, identity, max_artifact_bytes=_table(manifest)["size_bytes"]))
    )
    results["a budget below the table's size"] = _outcome(
        lambda: parse(manifest, identity, max_artifact_bytes=_table(manifest)["size_bytes"] - 1)
    )
    results["the identity is recorded as given"] = _outcome(
        lambda: [entry.catalog_sha256 for entry in parse(manifest, "e" * 64)]
    )
    results["dispatch, indented"] = _outcome(
        lambda: subject.catalogue.parse_manifest(
            json.dumps(manifest, indent=1).encode(),
            _sha(json.dumps(manifest, indent=1).encode()),
        )
    )
    results["dispatch, another identity"] = _outcome(
        lambda: subject.catalogue.parse_manifest(raw, "e" * 64)
    )
    results["dispatch"] = _outcome(
        lambda: [
            entry.definition.dataset_id for entry in subject.catalogue.parse_manifest(raw, identity)
        ]
    )
    return results


def _prepare(subject: Any, work: Path, **options: Any) -> Any:
    selection = options.pop("selection", {})
    batch = _batch(subject, work, **options)
    return _outcome(
        lambda: subject.catalogue.canonical(
            subject.generic.prepare_generic_manifest(**_selection(batch, **selection))[0]
        ).decode("utf-8")
    )


def preparation(subject: Any, work: Path) -> dict[str, Any]:
    """``prepare_generic_manifest`` and ``from_generic`` on changed batches and inputs."""
    generic = subject.generic
    results: dict[str, Any] = {}

    def batch_with(name: str, **options: Any) -> dict[str, Any]:
        return _batch(subject, work / name, **options)

    results["a manifest hash latest"] = _prepare(
        subject, work / "latest", selection={"manifest_sha256": "latest"}
    )
    results["a missing receipt"] = _prepare(
        subject, work / "missing", selection={"manifest_sha256": "e" * 64}
    )
    renamed = batch_with("renamed")
    receipt_path = renamed["root"] / "manifests" / f"{renamed['identity']}.json"
    receipt_path.rename(receipt_path.with_name(f"{'e' * 64}.json"))
    results["a renamed receipt"] = _outcome(
        lambda: generic.prepare_generic_manifest(**_selection(renamed, manifest_sha256="e" * 64))
    )
    indented = batch_with("indented")
    value = json.loads(
        (indented["root"] / "manifests" / f"{indented['identity']}.json").read_bytes()
    )
    payload = json.dumps(value, indent=1).encode()
    (indented["root"] / "manifests" / f"{_sha(payload)}.json").write_bytes(payload)
    results["an indented receipt"] = _outcome(
        lambda: generic.prepare_generic_manifest(
            **_selection(indented, manifest_sha256=_sha(payload))
        )
    )
    receipts: list[tuple[str, Callable[[dict[str, Any]], Any]]] = [
        ("a receipt field", lambda value: value.update(notes="x")),
        ("schema version True", lambda value: value.update(schema_version=True)),
        ("schema version 2", lambda value: value.update(schema_version=2)),
        ("another family", lambda value: value.update(family="generic-gold")),
        ("another repository", lambda value: value["registry"].update(repository="example/data")),
        ("another inventory", lambda value: value.update(inventory_sha256="0" * 64)),
        ("another catalogue", lambda value: value.update(catalog_sha256="0" * 64)),
        ("another recipe", lambda value: value.update(recipe_sha256="0" * 64)),
        ("another engine", lambda value: value.update(engine_version="v9.9.9")),
        ("another grain", lambda value: _table(value).update(grain=["year", "value"])),
        ("another nullability", lambda value: _column(value).update(nullable=True)),
        ("another format", lambda value: _table(value).update(format="csv.gz")),
        ("another source pin", lambda value: _input(value).update(sha256="f" * 64)),
        ("another source size", lambda value: _input(value).update(size_bytes=1)),
        ("no tables", lambda value: value.update(tables=[])),
        ("a second table", lambda value: _second_table(value, dataset_id="example.copy")),
        ("rows 0", lambda value: _table(value).update(rows=0)),
        ("a reserved family", lambda value: _table(value).update(dataset_id="ons-pay.x")),
    ]
    for name, change in receipts:
        results[f"receipt: {name}"] = _prepare(subject, work / name, receipt=change)
    results["recipe: a second table"] = _prepare(
        subject,
        work / "two tables",
        recipe=lambda value: value["tables"].append({**value["tables"][0], "dataset_id": "x.y"}),
    )
    changed = batch_with("changed recipe")
    changed["recipe"].write_bytes(changed["recipe"].read_bytes() + b"\n")
    results["recipe: changed after curation"] = _outcome(
        lambda: generic.prepare_generic_manifest(**_selection(changed))
    )
    results["another registry commit"] = _prepare(
        subject, work / "commit", selection={"registry_commit": "f" * 40}
    )
    results["redistribution not allowed"] = _prepare(
        subject,
        work / "denied",
        registry_catalogue=_registry_catalogue(redistribution="unknown"),
    )
    untitled = _registry_catalogue()
    untitled["datasets"][0]["title"] = ""
    results["an untitled registry dataset"] = _prepare(
        subject, work / "untitled", registry_catalogue=untitled
    )
    unlicensed = _registry_catalogue()
    del unlicensed["datasets"][0]["license"]["url"]
    results["a registry licence without a URL"] = _prepare(
        subject, work / "unlicensed", registry_catalogue=unlicensed
    )

    # The registry catalogue changes after the inventory read it: the inventory reports one hash,
    # the receipt records it, and the catalogue file holds other bytes.
    original_read = generic.read_inventory

    def read_inventory(manifest: Path, catalog: Path, *, expected_commit: str) -> Any:
        return replace(
            original_read(manifest, catalog, expected_commit=expected_commit),
            catalog_sha256="f" * 64,
        )

    with _swapped(generic, read_inventory=read_inventory):
        results["the registry catalogue changes after validation"] = _prepare(
            subject, work / "drift", receipt=lambda value: value.update(catalog_sha256="f" * 64)
        )
    budget = batch_with("budget")
    limit = len((budget["root"] / "manifests" / f"{budget['identity']}.json").read_bytes())
    with _swapped(generic, MAX_MANIFEST=limit):
        results["a manifest over the byte budget"] = _outcome(
            lambda: generic.prepare_generic_manifest(**_selection(budget))
        )
    with _swapped(generic, MAX_MANIFEST=limit - 1):
        results["a receipt over the byte budget"] = _outcome(
            lambda: generic.prepare_generic_manifest(**_selection(budget))
        )

    def recheck(name: str, **options: Any) -> Any:
        batch = batch_with(name, **options)
        return _outcome(
            lambda: [
                [candidate.metadata["dataset_id"], candidate.metadata["rows"]]
                for candidate in generic.from_generic(**_selection(batch))[1]
            ]
        )

    results["from_generic: unchanged"] = recheck("unchanged")
    results["from_generic: other Parquet bytes"] = recheck("bytes", payload=b"wrong bytes")
    results["from_generic: another row count"] = recheck("rows", rows=3)
    results["from_generic: another physical type"] = recheck("type", kind="BIGINT")
    missing = batch_with("missing parquet")
    (missing["root"] / "parquet" / f"{missing['parquet']}.parquet").unlink()
    results["from_generic: a missing Parquet file"] = _outcome(
        lambda: generic.from_generic(**_selection(missing))
    )
    reads: list[str] = []
    original_file = generic.read_file

    def read_file(path: Path, maximum: int) -> bytes:
        payload: bytes = original_file(path, maximum)
        reads.append(path.name)
        if path.suffix == ".parquet" and reads.count(path.name) == 2:
            return payload + b"\0"
        return payload

    swapped = batch_with("swapped")
    with _swapped(generic, read_file=read_file):
        results["from_generic: Parquet changes during verification"] = _outcome(
            lambda: generic.from_generic(**_selection(swapped))
        )
    results["from_generic: reads"] = [
        "<receipt>"
        if name == f"{swapped['identity']}.json"
        else name.replace(swapped["parquet"], "<parquet>")
        for name in reads
    ]
    return results


class _Store:
    """Records how the command opens storage: ``_store`` calls and resolved storage roles."""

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


def _command(subject: Any, arguments: list[str], **options: Any) -> dict[str, Any]:
    """Run the archive command in this process: its exit status, output and messages."""
    stdout, stderr = io.StringIO(), io.StringIO()
    status: object = 0
    main = sys.modules["__main__"]
    saved = (sys.argv[0], getattr(main, "__spec__", None))
    sys.argv[0] = PROGRAM
    main.__spec__ = None
    try:
        with _environment(COMMAND_ENVIRONMENT), redirect_stdout(stdout), redirect_stderr(stderr):
            subject.cli.main(arguments, environ=options.get("environ", {}))
    except SystemExit as exit:
        status = exit.code
    finally:
        sys.argv[0], main.__spec__ = saved
    return {"exit": status, "stdout": stdout.getvalue(), "stderr": stderr.getvalue()}


@contextmanager
def _operations(subject: Any) -> Iterator[None]:
    """No registered operations and no loaders: the command's built-in operations only."""
    point = type(subject.registry.COMMANDS)("research-data operations")
    with (
        _swapped(subject.registry, COMMANDS=point),
        _swapped(subject.cli, _REPORTS={}, _ARCHIVE_SOURCES={}, _CATALOG_QUERIES={}),
    ):
        yield


def command(subject: Any, work: Path) -> dict[str, Any]:
    """The archive command: plans, publication, discovery, loads, storage and every refusal."""
    labels = _Labels()
    archive, remote, cache = work / "archive", work / "remote", work / "cache"
    for path, label in (
        (archive, "<archive>"),
        (remote, "<remote>"),
        (cache, "<cache>"),
        (work, "<work>"),
    ):
        labels.path(path, label)
    batch = _batch(subject, work / "batch")
    selection = _arguments(batch)
    manifest, _ = subject.generic.prepare_generic_manifest(**_selection(batch))
    identity = _sha(subject.catalogue.canonical(manifest))
    local = ["--backend", "local", "--archive-root", str(archive), "--cache-root", str(cache)]
    pin = [
        "--dataset-id",
        DATASET,
        "--catalog-sha256",
        identity,
        "--parquet-sha256",
        batch["parquet"],
    ]
    runs: list[tuple[str, list[str], Mapping[str, str]]] = [
        ("plan", ["archive-generic", *selection], {}),
        ("plan with the r2 backend", ["archive-generic", *selection, "--backend", "r2"], {}),
        ("publish", ["archive-generic", *selection, *local, "--apply"], {}),
        ("publish again", ["archive-generic", *selection, *local, "--apply"], {}),
        ("list", ["list", *local], {}),
        ("search", ["search", "--query", "observations CC", *local], {}),
        ("search, no match", ["search", "--query", "absent", *local], {}),
        ("search, blank", ["search", "--query", "  ", *local], {}),
        ("search, no query", ["search", *local], {}),
        ("load", ["load", *pin, "--column", "year", *local], {}),
        ("load, all columns", ["load", *pin, *local], {}),
        ("load offline", ["load", *pin, "--column", "year", "--cache-root", str(cache)], {}),
        ("load offline, empty cache", ["load", *pin, "--cache-root", str(work / "empty")], {}),
        ("load, no artifact", ["load", *pin[:4], *local], {}),
        ("load, a latest catalogue", ["load", *pin[:3], "latest", *pin[4:], *local], {}),
        ("load, an unknown column", ["load", *pin, "--column", "missing", *local], {}),
        (
            "load, an unknown dataset",
            ["load", "--dataset-id", "example.absent", *pin[2:], *local],
            {},
        ),
        ("archive, no inputs", ["archive-generic", *selection[:-2]], {}),
        ("list --apply", ["list", *local, "--apply"], {}),
        ("load --apply", ["load", *pin, *local, "--apply"], {}),
        ("publish offline", ["archive-generic", *selection, "--apply"], {}),
        ("list, local without a root", ["list", "--backend", "local"], {}),
        (
            "list, a missing local root",
            ["list", "--backend", "local", "--archive-root", str(work / "absent")],
            {},
        ),
        (
            "publish, a new local root",
            [
                "archive-generic",
                *selection,
                "--backend",
                "local",
                "--archive-root",
                str(work / "new"),
                "--apply",
            ],
            {},
        ),
        ("list, r2 without settings", ["list", "--backend", "r2"], {}),
        ("list, r2 as reader", ["list", "--backend", "r2", "--cache-root", str(cache)], READER),
        (
            "list, r2 with the publisher's keys",
            ["list", "--backend", "r2", "--cache-root", str(cache)],
            PUBLISHER,
        ),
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
            "publish, r2 as reader",
            ["archive-generic", *selection, "--backend", "r2", "--apply"],
            READER,
        ),
        (
            "publish, r2",
            ["archive-generic", *selection, "--backend", "r2", "--apply"],
            PUBLISHER,
        ),
        (
            "publish, r2 legacy credentials",
            ["archive-generic", *selection, "--backend", "r2", "--apply"],
            {
                "DPL_S3_BUCKET": "example-bucket",
                "DPL_S3_ENDPOINT_URL": _ENDPOINT,
                "AWS_ACCESS_KEY_ID": "e" * 32,
                "AWS_SECRET_ACCESS_KEY": "f" * 64,
            },
        ),
        (
            "load, r2",
            ["load", *pin, "--backend", "r2", "--cache-root", str(work / "r2-cache")],
            READER,
        ),
    ]
    results: dict[str, Any] = {}
    recorder = _Store(subject, labels, remote)
    with (
        _operations(subject),
        _swapped(subject.cli, _store=recorder.open, resolve_object_store=recorder.resolved),
    ):
        for name, arguments, environ in runs:
            recorder.calls.clear()
            result = _command(subject, arguments, environ=environ)
            results[name] = labels.shown({**result, "storage": recorder.calls})
            results[f"{name}: files"] = labels.shown(
                {
                    "archive": _listing(archive),
                    "remote": _listing(remote),
                    "cache": _listing(cache),
                }
            )
        defaults: list[Any] = []

        def data_catalog(cache_root: Path, *, store: Any = None) -> Any:
            defaults.append(cache_root.relative_to(Path.home()).as_posix())
            return subject.catalogue.DataCatalog(work / "default-cache", store=store)

        with _swapped(subject.cli, DataCatalog=data_catalog):
            results["the default cache"] = {
                **_command(subject, ["list"]),
                "cache roots": defaults,
            }
    return results


def operations(subject: Any, work: Path) -> dict[str, Any]:
    """Operations a higher layer registers: their order, their runs and every conflict."""
    labels = _Labels()
    archive, cache = work / "archive", work / "cache"
    labels.path(archive, "<archive>")
    labels.path(cache, "<cache>")
    labels.path(work, "<work>")
    batch = _batch(subject, work / "batch")
    cli = subject.cli
    calls: list[Any] = []

    def report() -> dict[str, object]:
        calls.append("report")
        return {"models": ["example"]}

    def source(parser: Any, args: Any) -> Any:
        calls.append(["source", args.operation, args.dataset_id])
        return subject.generic.from_generic(**_selection(batch))

    def failing(parser: Any, args: Any) -> Any:
        raise RuntimeError("secret-bearing driver error")

    def query(parser: Any, args: Any) -> Any:
        if not args.dataset_id:
            parser.error("Select a dataset.")
        calls.append(["query", args.dataset_id])
        return lambda catalog: {"count": len(catalog.list()), "store": catalog.store is not None}

    local = ["--backend", "local", "--archive-root", str(archive), "--cache-root", str(cache)]
    results: dict[str, Any] = {}
    with _operations(subject):
        results["register"] = [
            _outcome(lambda: cli.register_report("models", report)),
            _outcome(lambda: cli.register_archive_source("archive-example", source)),
            _outcome(lambda: cli.register_archive_source("archive-failing", failing)),
            _outcome(lambda: cli.register_catalog_query("count", query)),
            _outcome(lambda: cli.register_report("models", report)),
        ]
        results["conflicts"] = [
            _outcome(lambda: cli.register_report("list", report)),
            _outcome(lambda: cli.register_report("archive-generic", report)),
            _outcome(lambda: cli.register_catalog_query("models", query)),
            _outcome(lambda: cli.register_archive_source("count", source)),
            _outcome(lambda: cli.register_archive_source("archive-example", failing)),
            _outcome(lambda: cli.register_report("models", lambda: {})),
        ]
        results["tables"] = [
            list(cli._REPORTS),
            list(cli._ARCHIVE_SOURCES),
            list(cli._CATALOG_QUERIES),
        ]
        for name, arguments in (
            ("report", ["models"]),
            ("report --apply", ["models", "--apply"]),
            ("source", ["archive-example", "--dataset-id", "example.x"]),
            ("source --apply", ["archive-example", *local, "--apply"]),
            ("failing source", ["archive-failing"]),
            ("query", ["count", "--dataset-id", "example.x", *local]),
            ("query, refused", ["count", *local]),
            ("an unknown option", ["archive-example", "--unknown"]),
        ):
            calls.clear()
            results[name] = labels.shown({**_command(subject, arguments), "calls": list(calls)})
    return results


def curated(subject: Any, work: Path) -> dict[str, Any]:
    """The lab's ``_batch``: curate a CSV with DuckDB, then archive it with the command."""
    labels = _Labels()
    for path, label in ((work / "archive", "<archive>"), (work, "<work>")):
        labels.path(path, label)
    cache = work / "cache"
    (cache / "sha256").mkdir(parents=True)
    (cache / "sha256" / _sha(RAW)).write_bytes(RAW)
    inventory_path = work / "inventory.json"
    inventory_path.write_bytes(_inventory_manifest([(SOURCE, RAW)]))
    catalogue_path = work / "catalog.json"
    catalogue_path.write_bytes(_canonical(_registry_catalogue()))
    recipe_path = work / "recipe.json"
    recipe_path.write_bytes(
        json.dumps(
            {
                "schema_version": 1,
                "tables": [
                    {
                        "dataset_id": DATASET,
                        "sources": [SOURCE],
                        "format": "csv",
                        "columns": _columns(),
                        "grain": ["year"],
                        "expected_rows": 2,
                    }
                ],
            }
        ).encode()
    )
    trusted = subject.inventory.read_inventory(
        inventory_path, catalogue_path, expected_commit=COMMIT
    )
    output = work / "silver"
    receipt = subject.curation.curate(
        subject.curation.read_plan(recipe_path, trusted),
        subject.mirror.RawResolver(cache),
        output,
    )
    batch = {
        "root": output,
        "identity": receipt["manifest_sha256"],
        "recipe": recipe_path,
        "inventory": inventory_path,
        "catalog": catalogue_path,
    }
    manifest, candidates = subject.generic.from_generic(**_selection(batch))
    raw = subject.catalogue.canonical(manifest)
    identity = _sha(raw)
    (table,) = receipt["tables"]
    connection = import_module("duckdb").connect(":memory:")
    try:
        engine = connection.execute("SELECT version()").fetchone()[0]
    finally:
        connection.close()
    labels.add(identity, "<catalogue>")
    labels.add(receipt["manifest_sha256"], "<curation manifest>")
    labels.add(table["parquet_sha256"], "<parquet>")
    with _operations(subject):
        plan = _command(subject, ["archive-generic", *_arguments(batch)])
        local = ["--backend", "local", "--archive-root", str(work / "archive"), "--apply"]
        publication = _command(subject, ["archive-generic", *_arguments(batch), *local])
    shown = labels.shown(json.loads(raw))
    shown["engine_version"] = "<SELECT version()>"
    shown["tables"][0]["size_bytes"] = "<size of parquet>"
    return {
        "checks": {
            "vintage_sha256 is the curation manifest": manifest["vintage_sha256"]
            == receipt["manifest_sha256"],
            "the curation manifest is the receipt's original bytes": _sha(
                (output / str(receipt["manifest"])).read_bytes()
            )
            == manifest["vintage_sha256"],
            "the engine is DuckDB's version()": manifest["engine_version"] == engine,
            "the candidate is the curated artifact": [
                str(candidate.path) for candidate in candidates
            ]
            == [str(output.resolve() / table["artifact"])],
            "the plan names the catalogue": json.loads(plan["stdout"])["catalog_sha256"]
            == identity,
            "the publication names the catalogue": json.loads(publication["stdout"])[
                "catalog_sha256"
            ]
            == identity,
        },
        "manifest keys": list(manifest),
        "manifest": shown,
        "plan": {"exit": plan["exit"], "stderr": plan["stderr"]},
        "publication": {"exit": publication["exit"], "stderr": publication["stderr"]},
        "archive": labels.shown(_listing(work / "archive")),
        PARQUET: {
            "curation manifest": receipt["manifest_sha256"],
            "parquet": table["parquet_sha256"],
            "catalog_sha256": identity,
            "manifest": raw.decode("utf-8"),
            "plan": labels.shown(plan["stdout"]),
            "publication": labels.shown(publication["stdout"]),
        },
    }


def scenarios() -> dict[str, Callable[[Any, Path], Any]]:
    return {
        "constants": constants,
        "prepared": prepared,
        "published": published,
        "manifests": manifests,
        "preparation": preparation,
        "command": command,
        "operations": operations,
        "curated": curated,
    }


# End of the scenario code.

FROZEN: dict[str, Any] = {
    "constants": {
        "repository": "DiogoRibeiro7/data",
        "reserved": ["gdp-resilience", "ons-pay"],
        "source_id": "[a-z0-9]+(?:-[a-z0-9]+)*",
        "types": ["BIGINT", "BOOLEAN", "DATE", "DOUBLE", "INTEGER", "TIMESTAMP", "VARCHAR"],
        "formats": [
            "csv",
            "csv.gz",
            "json",
            "jsonl",
            "jsonstat",
            "parquet",
            "sdmx-csv",
            "worldbank-json",
        ],
        "receipt_fields": [
            "catalog_sha256",
            "engine_version",
            "family",
            "inventory_sha256",
            "recipe_sha256",
            "registry",
            "schema_version",
            "tables",
        ],
        "table_fields": [
            "artifact",
            "columns",
            "dataset_id",
            "format",
            "grain",
            "layer",
            "model_version",
            "parquet_sha256",
            "rows",
            "size_bytes",
            "sources",
        ],
        "metadata_url": [
            (
                "https://github.com/DiogoRibeiro7/data/blob/"
                "0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml"
            ),
            (
                "https://github.com/DiogoRibeiro7/data/blob/"
                "ffffffffffffffffffffffffffffffffffffffff/datasets/house-techno-origins-and-"
                "earnings-2026-12-01/metadata.yaml"
            ),
        ],
        "receipt_bytes": (
            '{"schema_version":1,"tables":[{"a":1.5,"b":null}],"title":"Caf\\u00e9"}\n'
        ),
        "receipt_bytes is the curation encoding": True,
        "defaults": {
            "parse_generic_manifest": {"max_artifact_bytes": 67108864},
            "prepare_generic_manifest": {"max_artifact_bytes": 67108864},
        },
        "registered version 2 parser": True,
        "register again": None,
        "another version 2 parser": (
            "raised RegistryError: Conflicting parser for manifest schema version 2."
        ),
        "command": {
            "all": [
                "CURATED_PREFIX",
                "ArchiveSource",
                "CatalogQuery",
                "Report",
                "main",
                "register_archive_source",
                "register_catalog_query",
                "register_report",
            ],
            "built_in": ["list", "search", "archive-generic", "load"],
            "curated_prefix": "research/curated",
            "description": "Discover, archive and reuse immutable analytical data across articles.",
            "main defaults": {"environ": None},
        },
    },
    "prepared": {
        "curation manifest": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
        "recipe_sha256": "4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb",
        "plan": ["example.observations"],
        "manifest keys": [
            "catalog_sha256",
            "engine_version",
            "family",
            "inventory_sha256",
            "recipe_sha256",
            "registry",
            "schema_version",
            "tables",
            "vintage_sha256",
            "sources",
        ],
        "manifest": (
            '{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081",'
            '"engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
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
            '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"}\n'
        ),
        "catalog_sha256": "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
        "checks": {
            "the manifest is canonical": True,
            "vintage_sha256 names the curation manifest": True,
            "the receipt's original bytes hash to vintage_sha256": True,
            "_receipt_bytes gives the receipt's original bytes": True,
            "every metadata URL is pinned to the registry commit": True,
            "from_generic returns the same manifest": True,
        },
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
                    "size_bytes": 338,
                    "catalog_sha256": (
                        "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc"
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
                            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                            "title": "Example annual observations",
                            "description": "Reviewed source values",
                            "source": {
                                "publisher": "Example publisher",
                                "url": "https://example.org/source",
                                "snapshot": "2021",
                            },
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "redistribution": "allowed",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/"
                                "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                "metadata.yaml"
                            ),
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
                "definition": [
                    "example.observations",
                    "silver",
                    "Example annual observations",
                    [["year", "INTEGER"], ["value", "DOUBLE"]],
                    ["year"],
                    None,
                    None,
                    ["example"],
                    None,
                ],
                "fields": {
                    "catalog_sha256": (
                        "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc"
                    ),
                    "vintage_sha256": (
                        "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d"
                    ),
                    "parquet_sha256": (
                        "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                    ),
                    "size_bytes": 338,
                    "rows": 2,
                    "first_year": None,
                    "last_year": None,
                    "geographies": [],
                    "sources": [
                        {
                            "dataset_id": "example",
                            "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                            "title": "Example annual observations",
                            "description": "Reviewed source values",
                            "source": {
                                "publisher": "Example publisher",
                                "url": "https://example.org/source",
                                "snapshot": "2021",
                            },
                            "license_name": "CC BY 4.0",
                            "license_url": "https://creativecommons.org/licenses/by/4.0/",
                            "redistribution": "allowed",
                            "metadata_url": (
                                "https://github.com/DiogoRibeiro7/data/blob/"
                                "0123456789abcdef0123456789abcdef01234567/datasets/example/"
                                "metadata.yaml"
                            ),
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
                    "model_sql_sha256": None,
                },
            }
        ],
        "dispatched": [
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
                "size_bytes": 338,
                "catalog_sha256": (
                    "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc"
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
            }
        ],
        "candidates": [
            [
                {
                    "artifact": (
                        "parquet/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                        "parquet"
                    ),
                    "columns": [
                        {"name": "year", "nullable": False, "type": "INTEGER"},
                        {"name": "value", "nullable": True, "type": "DOUBLE"},
                    ],
                    "dataset_id": "example.observations",
                    "format": "csv",
                    "grain": ["year"],
                    "layer": "silver",
                    "model_version": 1,
                    "parquet_sha256": (
                        "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734"
                    ),
                    "rows": 2,
                    "size_bytes": 338,
                    "sources": [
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
                (
                    "<work>/silver/parquet/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204"
                    "f2288734.parquet"
                ),
            ]
        ],
    },
    "published": {
        "v1 publication": {
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "vintage_sha256": "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f",
            "tables": [
                {
                    "dataset_id": "ons-pay.geography_year",
                    "model_version": 1,
                    "layer": "gold",
                    "description": (
                        "Unweighted distributions of area-level weekly pay by geography type; not "
                        "national pay"
                    ),
                    "columns": [
                        {"name": "geography", "type": "VARCHAR", "unit": None},
                        {"name": "pay_year", "type": "INTEGER", "unit": "calendar_year"},
                        {"name": "areas_total", "type": "BIGINT", "unit": "count"},
                        {"name": "areas_with_pay", "type": "BIGINT", "unit": "count"},
                        {"name": "areas_without_pay", "type": "BIGINT", "unit": "count"},
                        {
                            "name": "min_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "median_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {
                            "name": "max_area_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                        {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                    ],
                    "grain": ["geography", "pay_year"],
                    "year_column": "pay_year",
                    "geography_column": "geography",
                    "first_year": 2022,
                    "last_year": 2025,
                    "geographies": ["Local Authority District", "Region"],
                    "rows": 5,
                    "size_bytes": 2427,
                    "catalog_sha256": (
                        "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
                    ),
                    "vintage_sha256": (
                        "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f"
                    ),
                    "parquet_sha256": (
                        "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970"
                    ),
                    "sources": [
                        {
                            "citation": "ONS, Synthetic gross median weekly pay",
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "license_name": "Open Government Licence v3.0",
                            "license_url": (
                                "https://www.nationalarchives.gov.uk/doc/open-government-licence/"
                                "version/3/"
                            ),
                            "manifest_sha256": (
                                "b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf"
                            ),
                            "objects": [
                                {
                                    "path": (
                                        "datasets/ons-gross-median-weekly-pay/raw/gross-median-"
                                        "weekly-pay.csv"
                                    ),
                                    "sha256": (
                                        "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957"
                                        "df90fc"
                                    ),
                                }
                            ],
                            "registry_commit": "dce77fb3c85cd22f59a928729209dc039aabf164",
                            "source": {
                                "publisher": "Office for National Statistics",
                                "retrieved_at": "2026-10-31",
                                "snapshot": "synthetic",
                                "url": "https://example.org/ons",
                            },
                        }
                    ],
                    "registry_repository": "DiogoRibeiro7/data",
                    "model_sql_sha256": None,
                    "postgres_relation": "public.ons_pay_geography_year",
                    "state": "archived_parquet",
                },
                {
                    "dataset_id": "ons-pay.local_authority_yoy",
                    "model_version": 1,
                    "layer": "gold",
                    "description": (
                        "Local authority nominal weekly pay and adjacent-year percentage changes"
                    ),
                    "columns": [
                        {"name": "area_code", "type": "VARCHAR", "unit": None},
                        {"name": "area_name", "type": "VARCHAR", "unit": None},
                        {"name": "reference_date", "type": "DATE", "unit": None},
                        {"name": "pay_year", "type": "INTEGER", "unit": "calendar_year"},
                        {
                            "name": "weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {"name": "status_code", "type": "VARCHAR", "unit": None},
                        {"name": "previous_year", "type": "INTEGER", "unit": "calendar_year"},
                        {
                            "name": "previous_weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {"name": "yoy_nominal_pct", "type": "DOUBLE", "unit": "percent_change"},
                        {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                        {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                    ],
                    "grain": ["area_code", "pay_year"],
                    "year_column": "pay_year",
                    "geography_column": "area_code",
                    "first_year": 2022,
                    "last_year": 2025,
                    "geographies": ["A001", "B001"],
                    "rows": 6,
                    "size_bytes": 2601,
                    "catalog_sha256": (
                        "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
                    ),
                    "vintage_sha256": (
                        "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f"
                    ),
                    "parquet_sha256": (
                        "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d"
                    ),
                    "sources": [
                        {
                            "citation": "ONS, Synthetic gross median weekly pay",
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "license_name": "Open Government Licence v3.0",
                            "license_url": (
                                "https://www.nationalarchives.gov.uk/doc/open-government-licence/"
                                "version/3/"
                            ),
                            "manifest_sha256": (
                                "b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf"
                            ),
                            "objects": [
                                {
                                    "path": (
                                        "datasets/ons-gross-median-weekly-pay/raw/gross-median-"
                                        "weekly-pay.csv"
                                    ),
                                    "sha256": (
                                        "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957"
                                        "df90fc"
                                    ),
                                }
                            ],
                            "registry_commit": "dce77fb3c85cd22f59a928729209dc039aabf164",
                            "source": {
                                "publisher": "Office for National Statistics",
                                "retrieved_at": "2026-10-31",
                                "snapshot": "synthetic",
                                "url": "https://example.org/ons",
                            },
                        }
                    ],
                    "registry_repository": "DiogoRibeiro7/data",
                    "model_sql_sha256": None,
                    "postgres_relation": "public.ons_pay_local_authority_yoy",
                    "state": "archived_parquet",
                },
                {
                    "dataset_id": "ons-pay.observations",
                    "model_version": 1,
                    "layer": "silver",
                    "description": (
                        "ONS nominal gross median weekly pay, confidence intervals and suppression "
                        "flags"
                    ),
                    "columns": [
                        {"name": "area_code", "type": "VARCHAR", "unit": None},
                        {"name": "area_name", "type": "VARCHAR", "unit": None},
                        {"name": "geography", "type": "VARCHAR", "unit": None},
                        {"name": "reference_date", "type": "DATE", "unit": None},
                        {"name": "pay_year", "type": "INTEGER", "unit": "calendar_year"},
                        {
                            "name": "weekly_pay_gbp",
                            "type": "DOUBLE",
                            "unit": "nominal_gbp_per_week",
                        },
                        {"name": "lci_95_gbp", "type": "DOUBLE", "unit": "nominal_gbp_per_week"},
                        {"name": "uci_95_gbp", "type": "DOUBLE", "unit": "nominal_gbp_per_week"},
                        {"name": "status_code", "type": "VARCHAR", "unit": None},
                        {"name": "notes", "type": "VARCHAR", "unit": None},
                        {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                        {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                    ],
                    "grain": ["area_code", "reference_date"],
                    "year_column": "pay_year",
                    "geography_column": "area_code",
                    "first_year": 2022,
                    "last_year": 2025,
                    "geographies": ["A001", "B001", "R001"],
                    "rows": 7,
                    "size_bytes": 2658,
                    "catalog_sha256": (
                        "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
                    ),
                    "vintage_sha256": (
                        "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f"
                    ),
                    "parquet_sha256": (
                        "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec"
                    ),
                    "sources": [
                        {
                            "citation": "ONS, Synthetic gross median weekly pay",
                            "dataset_id": "ons-gross-median-weekly-pay",
                            "license_name": "Open Government Licence v3.0",
                            "license_url": (
                                "https://www.nationalarchives.gov.uk/doc/open-government-licence/"
                                "version/3/"
                            ),
                            "manifest_sha256": (
                                "b25c8303ffef9069582e9618d987de083cf7c8e532e115425fc9c6c643316dbf"
                            ),
                            "objects": [
                                {
                                    "path": (
                                        "datasets/ons-gross-median-weekly-pay/raw/gross-median-"
                                        "weekly-pay.csv"
                                    ),
                                    "sha256": (
                                        "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957"
                                        "df90fc"
                                    ),
                                }
                            ],
                            "registry_commit": "dce77fb3c85cd22f59a928729209dc039aabf164",
                            "source": {
                                "publisher": "Office for National Statistics",
                                "retrieved_at": "2026-10-31",
                                "snapshot": "synthetic",
                                "url": "https://example.org/ons",
                            },
                        }
                    ],
                    "registry_repository": "DiogoRibeiro7/data",
                    "model_sql_sha256": None,
                    "postgres_relation": None,
                    "state": "archived_parquet",
                },
            ],
            "files_published": 3,
            "files_reused": 0,
            "catalogue_published": True,
        },
        "publication": {
            "catalog_sha256": "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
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
                    "size_bytes": 338,
                    "catalog_sha256": (
                        "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc"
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
                }
            ],
            "files_published": 1,
            "files_reused": 0,
            "catalogue_published": True,
        },
        "written": [
            "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
            "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
            "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734.parquet",
            "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet",
            "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet",
            "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet",
        ],
        "replay": {
            "catalog_sha256": "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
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
                    "size_bytes": 338,
                    "catalog_sha256": (
                        "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc"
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
                }
            ],
            "files_published": 0,
            "files_reused": 1,
            "catalogue_published": False,
        },
        "after replay": [
            "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
            "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
            "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734.parquet",
            "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet",
            "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet",
            "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet",
        ],
        "listed": [
            [
                "ons-pay.geography_year",
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
                "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f",
            ],
            [
                "ons-pay.local_authority_yoy",
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
                "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f",
            ],
            [
                "ons-pay.observations",
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
                "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f",
            ],
            [
                "example.observations",
                "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
                "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
            ],
        ],
        "searches": {
            "example": [
                "ons-pay.geography_year",
                "ons-pay.local_authority_yoy",
                "ons-pay.observations",
                "example.observations",
            ],
            "CC BY": [
                "ons-pay.geography_year",
                "ons-pay.local_authority_yoy",
                "ons-pay.observations",
                "example.observations",
            ],
            "year value": ["example.observations"],
            "weekly pay": [
                "ons-pay.geography_year",
                "ons-pay.local_authority_yoy",
                "ons-pay.observations",
            ],
            "absent": [],
        },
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
            "size_bytes": 338,
            "catalog_sha256": "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
            "parquet_sha256": "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734",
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
            "state": "archived_parquet",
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
        },
        "pin": [
            "example.observations",
            "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
            "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734",
            ["year"],
        ],
        "load": {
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
            "catalog_sha256": "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
            "parquet_sha256": "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734",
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
            "state": "archived_parquet",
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
            "path": (
                "<cache>/parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f228873"
                "4.parquet"
            ),
            "selected_columns": ["year"],
        },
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
            "size_bytes": 338,
            "catalog_sha256": "6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc",
            "vintage_sha256": "6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",
            "parquet_sha256": "1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734",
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
            "state": "archived_parquet",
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
            "path": (
                "<cache>/parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f228873"
                "4.parquet"
            ),
            "selected_columns": ["year"],
        },
        "cache": [
            "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
            "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
            "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734.parquet",
        ],
        "missing column": (
            "raised ResearchDataError: Invalid column selection for the pinned schema."
        ),
        "corrupt cache": (
            "raised ResearchDataError: Parquet checksum or size differs from the selected version."
        ),
        "corrupt cache offline": (
            "raised ResearchDataError: Parquet checksum or size differs from the selected version."
        ),
    },
    "manifests": {
        "unchanged": ["example.observations"],
        "an extra envelope field": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "no sources": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "no vintage": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "schema version 1": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "schema version 3": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "schema version True": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "schema version 2.0": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "schema version '2'": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "another family": "raised ResearchDataError: Invalid generic catalogue envelope.",
        "registry not a mapping": "raised ResearchDataError: Expected generic catalogue metadata.",
        "registry with a branch": "raised ResearchDataError: Invalid generic registry selection.",
        "another repository": "raised ResearchDataError: Invalid generic registry selection.",
        "a short commit": "raised ResearchDataError: Invalid generic registry selection.",
        "an uppercase commit": "raised ResearchDataError: Invalid generic registry selection.",
        "a commit that is not text": "raised ResearchDataError: Invalid generic catalogue text.",
        "a changed vintage": (
            "raised ResearchDataError: Generic catalogue does not bind the curation manifest."
        ),
        "vintage latest": "raised ResearchDataError: Expected a complete SHA-256.",
        "a changed receipt": (
            "raised ResearchDataError: Generic catalogue does not bind the curation manifest."
        ),
        "inventory hash latest": "raised ResearchDataError: Expected a complete SHA-256.",
        "catalogue hash uppercase": "raised ResearchDataError: Expected a complete SHA-256.",
        "recipe hash short": "raised ResearchDataError: Expected a complete SHA-256.",
        "empty engine": "raised ResearchDataError: Invalid generic catalogue text.",
        "engine not text": "raised ResearchDataError: Invalid generic catalogue text.",
        "engine of 16384 characters": ["example.observations"],
        "engine of 16385 characters": "raised ResearchDataError: Invalid generic catalogue text.",
        "sources empty": (
            "raised ResearchDataError: Expected a nonempty generic metadata inventory."
        ),
        "sources not a list": (
            "raised ResearchDataError: Expected a nonempty generic metadata inventory."
        ),
        "a source not a mapping": "raised ResearchDataError: Expected generic catalogue metadata.",
        "a source dataset ID": (
            "raised ResearchDataError: Invalid generic source identity or licence."
        ),
        "a source commit": "raised ResearchDataError: Invalid generic source identity or licence.",
        "a metadata URL": "raised ResearchDataError: Invalid generic source identity or licence.",
        "redistribution denied": (
            "raised ResearchDataError: Invalid generic source identity or licence."
        ),
        "a duplicated source": (
            "raised ResearchDataError: Invalid generic source identity or licence."
        ),
        "an empty title": "raised ResearchDataError: Invalid generic catalogue text.",
        "no description": "raised ResearchDataError: Invalid generic catalogue text.",
        "a licence URL": "raised ResearchDataError: Invalid generic catalogue text.",
        "no provider": "raised ResearchDataError: Expected generic catalogue metadata.",
        "no snapshot": "raised ResearchDataError: Invalid generic catalogue text.",
        "an unreferenced source": (
            "raised ResearchDataError: Generic catalogue contains unreferenced sources."
        ),
        "tables empty": "raised ResearchDataError: Expected a nonempty generic metadata inventory.",
        "a table field": "raised ResearchDataError: Unexpected generic table metadata.",
        "no rows": "raised ResearchDataError: Unexpected generic table metadata.",
        "a dataset ID": "raised ResearchDataError: Invalid or duplicated generic analytical model.",
        "no namespace": "raised ResearchDataError: Invalid or duplicated generic analytical model.",
        "gdp-resilience": (
            "raised ResearchDataError: Invalid or duplicated generic analytical model."
        ),
        "ons-pay": "raised ResearchDataError: Invalid or duplicated generic analytical model.",
        "a duplicated table": (
            "raised ResearchDataError: Invalid or duplicated generic analytical model."
        ),
        "layer gold": "raised ResearchDataError: Invalid or duplicated generic analytical model.",
        "model version True": (
            "raised ResearchDataError: Invalid or duplicated generic analytical model."
        ),
        "model version 2": (
            "raised ResearchDataError: Invalid or duplicated generic analytical model."
        ),
        "format xlsx": "raised ResearchDataError: Invalid or duplicated generic analytical model.",
        "format not text": "raised ResearchDataError: Invalid generic catalogue text.",
        "format jsonstat": ["example.observations"],
        "columns empty": (
            "raised ResearchDataError: Expected a nonempty generic metadata inventory."
        ),
        "a column unit": "raised ResearchDataError: Invalid generic column contract.",
        "a column name": "raised ResearchDataError: Invalid generic column contract.",
        "a column twice": "raised ResearchDataError: Invalid generic column contract.",
        "a column type": "raised ResearchDataError: Invalid generic column contract.",
        "nullable 0": "raised ResearchDataError: Invalid generic column contract.",
        "grain empty": "raised ResearchDataError: Invalid generic natural grain.",
        "grain text": "raised ResearchDataError: Invalid generic natural grain.",
        "grain number": "raised ResearchDataError: Invalid generic natural grain.",
        "grain twice": "raised ResearchDataError: Invalid generic natural grain.",
        "grain nullable": "raised ResearchDataError: Invalid generic natural grain.",
        "grain unknown": "raised ResearchDataError: Invalid generic natural grain.",
        "parquet hash latest": "raised ResearchDataError: Expected a complete SHA-256.",
        "another artifact": (
            "raised ResearchDataError: Generic artifact path differs from its digest."
        ),
        "a v1 artifact key": (
            "raised ResearchDataError: Generic artifact path differs from its digest."
        ),
        "no table sources": (
            "raised ResearchDataError: Expected a nonempty generic metadata inventory."
        ),
        "a path in another dataset": (
            "raised ResearchDataError: Invalid or duplicate generic source path."
        ),
        "a path with ..": "raised ResearchDataError: Invalid or duplicate generic source path.",
        "a path with an empty part": (
            "raised ResearchDataError: Invalid or duplicate generic source path."
        ),
        "a path with a backslash": (
            "raised ResearchDataError: Invalid or duplicate generic source path."
        ),
        "a path with a control character": (
            "raised ResearchDataError: Invalid or duplicate generic source path."
        ),
        "a path twice": "raised ResearchDataError: Invalid or duplicate generic source path.",
        "an input field": "raised ResearchDataError: Invalid or duplicate generic source path.",
        "an input hash": "raised ResearchDataError: Expected a complete SHA-256.",
        "an input size": "raised ResearchDataError: Invalid generic catalogue count or size.",
        "an input size True": "raised ResearchDataError: Invalid generic catalogue count or size.",
        "an input dataset": "raised ResearchDataError: Invalid or duplicate generic source path.",
        "an unattributed input": "raised ResearchDataError: Missing generic source attribution.",
        "conflicting pins": "raised ResearchDataError: Conflicting generic source pins.",
        "the same pins in two tables": ["example.aaa", "example.observations"],
        "rows 0": "raised ResearchDataError: Invalid generic catalogue count or size.",
        "rows True": "raised ResearchDataError: Invalid generic catalogue count or size.",
        "size 0": "raised ResearchDataError: Invalid generic catalogue count or size.",
        "size 64 MiB": ["example.observations"],
        "size over 64 MiB": "raised ResearchDataError: Invalid generic catalogue count or size.",
        "a budget of the table's size": 1,
        "a budget below the table's size": (
            "raised ResearchDataError: Invalid generic catalogue count or size."
        ),
        "the identity is recorded as given": [
            "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
        ],
        "dispatch, indented": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "dispatch, another identity": (
            "raised ResearchDataError: Catalogue checksum or byte budget differs."
        ),
        "dispatch": ["example.observations"],
    },
    "preparation": {
        "a manifest hash latest": "raised ResearchDataError: Expected a complete SHA-256.",
        "a missing receipt": "raised ResearchDataError: Expected a regular local artifact.",
        "a renamed receipt": (
            "raised ResearchDataError: Generic curation manifest checksum differs."
        ),
        "an indented receipt": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: a receipt field": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: schema version True": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: schema version 2": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: another family": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: another repository": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: another inventory": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: another catalogue": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: another recipe": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "receipt: another engine": (
            '{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081",'
            '"engine_version":"v9.9.9","family":"generic-silver","inventory_sha256":'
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
            '"66bd48bc2ec5bd4788fd62e79ff87746df71b33b4f97d3a095e98aab4937bbc7"}\n'
        ),
        "receipt: another grain": (
            "raised ResearchDataError: Generic table differs from the reviewed recipe."
        ),
        "receipt: another nullability": (
            "raised ResearchDataError: Generic table differs from the reviewed recipe."
        ),
        "receipt: another format": (
            "raised ResearchDataError: Generic table differs from the reviewed recipe."
        ),
        "receipt: another source pin": (
            "raised ResearchDataError: Generic table differs from the reviewed recipe."
        ),
        "receipt: another source size": (
            "raised ResearchDataError: Generic table differs from the reviewed recipe."
        ),
        "receipt: no tables": (
            "raised ResearchDataError: Expected a nonempty generic metadata inventory."
        ),
        "receipt: a second table": "raised ResearchDataError: Incomplete generic curation batch.",
        "receipt: rows 0": "raised ResearchDataError: Invalid generic catalogue count or size.",
        "receipt: a reserved family": (
            "raised ResearchDataError: Generic table differs from the reviewed recipe."
        ),
        "recipe: a second table": "raised ResearchDataError: Incomplete generic curation batch.",
        "recipe: changed after curation": (
            "raised ResearchDataError: Curation manifest differs from the trusted plan."
        ),
        "another registry commit": (
            "raised RawDataError: Mirror inventory commit or key format does not match."
        ),
        "redistribution not allowed": (
            "raised ResearchDataError: Generic source is not approved for redistribution."
        ),
        "an untitled registry dataset": "raised ResearchDataError: Invalid generic catalogue text.",
        "a registry licence without a URL": (
            "raised ResearchDataError: Invalid generic catalogue text."
        ),
        "the registry catalogue changes after validation": (
            "raised ResearchDataError: Registry catalogue changed after validation."
        ),
        "a manifest over the byte budget": (
            "raised ResearchDataError: Generic catalogue exceeds its byte budget."
        ),
        "a receipt over the byte budget": (
            "raised ResearchDataError: File exceeds the configured byte budget."
        ),
        "from_generic: unchanged": [["example.observations", 2]],
        "from_generic: other Parquet bytes": (
            "raised ResearchDataError: Generic Parquet bytes differ from the curation manifest."
        ),
        "from_generic: another row count": (
            "raised ResearchDataError: Generic row count differs from the curation manifest."
        ),
        "from_generic: another physical type": (
            "raised CurationError: Curated schema differs from the declared model."
        ),
        "from_generic: a missing Parquet file": (
            "raised ResearchDataError: Expected a regular local artifact."
        ),
        "from_generic: Parquet changes during verification": (
            "raised ResearchDataError: Generic Parquet changed during verification."
        ),
        "from_generic: reads": [
            "<receipt>",
            "catalog.json",
            "<parquet>.parquet",
            "<parquet>.parquet",
        ],
    },
    "command": {
        "plan": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","operation":"archive_plan","tables":[{"catalog_sha256":'
                '"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc","columns":'
                '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","dataset_id":'
                '"example.observations","description":"Example annual observations","engine_'
                'version":"v2.0.1","first_year":null,"geographies":[],"geography_column":null,'
                '"grain":["year"],"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f4'
                '20f6082ba0ebd34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6'
                'a0f14ec204f2288734","postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":'
                '[{"dataset_id":"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d","writes":false}\n'
            ),
            "stderr": "",
            "storage": [],
        },
        "plan: files": {"archive": "<absent>", "remote": "<absent>", "cache": "<absent>"},
        "plan with the r2 backend": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","operation":"archive_plan","tables":[{"catalog_sha256":'
                '"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc","columns":'
                '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","dataset_id":'
                '"example.observations","description":"Example annual observations","engine_'
                'version":"v2.0.1","first_year":null,"geographies":[],"geography_column":null,'
                '"grain":["year"],"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f4'
                '20f6082ba0ebd34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6'
                'a0f14ec204f2288734","postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":'
                '[{"dataset_id":"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d","writes":false}\n'
            ),
            "stderr": "",
            "storage": [],
        },
        "plan with the r2 backend: files": {
            "archive": "<absent>",
            "remote": "<absent>",
            "cache": "<absent>",
        },
        "publish": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","catalogue_published":true,"files_published":1,"files_reused":0,"tables":'
                '[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8e'
                'dc","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d"}\n'
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": True,
                    "root": None,
                }
            ],
        },
        "publish: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": "<absent>",
        },
        "publish again": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","catalogue_published":false,"files_published":0,"files_reused":1,"tables":'
                '[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8e'
                'dc","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d"}\n'
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<archive>",
                    "settings": [],
                    "write": True,
                    "root": None,
                }
            ],
        },
        "publish again: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": "<absent>",
        },
        "list": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d7'
                '8b3ad3d02b8edc","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json"
            ],
        },
        "search": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d7'
                '8b3ad3d02b8edc","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json"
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json"
            ],
        },
        "search, blank": {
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
                "{list,search,archive-generic,load}\nresearch-data: error: Supply a nonempty --"
                "query.\n"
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json"
            ],
        },
        "search, no query": {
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
                "{list,search,archive-generic,load}\nresearch-data: error: Supply a nonempty --"
                "query.\n"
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json"
            ],
        },
        "load": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","path":'
                '"<cache>/parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f22887'
                '34.parquet","postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"selected_columns":["year"],"size_'
                'bytes":338,"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"sources":[{"dataset_id":"example","description":'
                '"Reviewed source values","license_name":"CC BY 4.0","license_url":"https://'
                'creativecommons.org/licenses/by/4.0/","metadata_url":"https://github.com/'
                "DiogoRibeiro7/data/blob/0123456789abcdef0123456789abcdef01234567/datasets/example/"
                'metadata.yaml","objects":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
        "load: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load, all columns": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","path":'
                '"<cache>/parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f22887'
                '34.parquet","postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"selected_columns":["year","value"],'
                '"size_bytes":338,"source_inputs":[{"dataset_id":"example","path":"datasets/'
                'example/raw/observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6'
                'df8bd43ba1801e646ac043","size_bytes":26}],"sources":[{"dataset_id":"example",'
                '"description":"Reviewed source values","license_name":"CC BY 4.0","license_url":'
                '"https://creativecommons.org/licenses/by/4.0/","metadata_url":"https://github.com/'
                "DiogoRibeiro7/data/blob/0123456789abcdef0123456789abcdef01234567/datasets/example/"
                'metadata.yaml","objects":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
        "load, all columns: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load offline": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","path":'
                '"<cache>/parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f22887'
                '34.parquet","postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"selected_columns":["year"],"size_'
                'bytes":338,"source_inputs":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"sources":[{"dataset_id":"example","description":'
                '"Reviewed source values","license_name":"CC BY 4.0","license_url":"https://'
                'creativecommons.org/licenses/by/4.0/","metadata_url":"https://github.com/'
                "DiogoRibeiro7/data/blob/0123456789abcdef0123456789abcdef01234567/datasets/example/"
                'metadata.yaml","objects":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load offline, empty cache": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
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
        "load offline, empty cache: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load, no artifact": {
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
                "{list,search,archive-generic,load}\nresearch-data: error: Select the exact "
                "dataset, catalogue and artifact SHA-256.\n"
            ),
            "storage": [],
        },
        "load, no artifact: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load, a latest catalogue": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
            ),
            "storage": [],
        },
        "load, a latest catalogue: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load, an unknown column": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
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
        "load, an unknown column: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load, an unknown dataset": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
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
        "load, an unknown dataset: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "archive, no inputs": {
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
                "{list,search,archive-generic,load}\nresearch-data: error: Select the generic "
                "curation manifest and exact trusted inputs.\n"
            ),
            "storage": [],
        },
        "archive, no inputs: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "list --apply": {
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
                "{list,search,archive-generic,load}\nresearch-data: error: --apply is only for "
                "verified archival operations.\n"
            ),
            "storage": [],
        },
        "list --apply: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load --apply": {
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
                "{list,search,archive-generic,load}\nresearch-data: error: --apply is only for "
                "verified archival operations.\n"
            ),
            "storage": [],
        },
        "load --apply: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "publish offline": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
            ),
            "storage": [
                {
                    "backend": "offline",
                    "archive_root": None,
                    "settings": [],
                    "write": True,
                    "root": None,
                }
            ],
        },
        "publish offline: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "list, local without a root": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "list, a missing local root": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "publish, a new local root": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","catalogue_published":true,"files_published":1,"files_reused":0,"tables":'
                '[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8e'
                'dc","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d"}\n'
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "local",
                    "archive_root": "<work>/new",
                    "settings": [],
                    "write": True,
                    "root": None,
                }
            ],
        },
        "publish, a new local root: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": "<absent>",
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "list, r2 as reader": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d7'
                '8b3ad3d02b8edc","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": [],
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "list, r2 with the publisher's keys": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d7'
                '8b3ad3d02b8edc","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                "null}]}\n"
            ),
            "stderr": "",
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
                            "DPL_CURATED_ACCESS_KEY_ID",
                            "DPL_CURATED_SECRET_ACCESS_KEY",
                        ],
                        "least_privilege": False,
                        "legacy_settings": [],
                        "sources": {
                            "bucket": "DPL_CURATED_BUCKET (process environment)",
                            "credentials": "DPL_CURATED_ACCESS_KEY_ID (process environment)",
                            "endpoint": "DPL_CURATED_ENDPOINT (process environment)",
                        },
                    },
                },
            ],
        },
        "list, r2 with the publisher's keys: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": [],
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "list, r2 with explicit location": {
            "exit": 0,
            "stdout": (
                '{"datasets":[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d7'
                '8b3ad3d02b8edc","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1'
                '409ff32e4d","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": [],
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "publish, r2 as reader": {
            "exit": 2,
            "stdout": "",
            "stderr": (
                "Object storage role curated-publish is not usable.; missing: DPL_CURATED_ACCESS_"
                "KEY_ID, DPL_CURATED_SECRET_ACCESS_KEY\n"
            ),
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
        },
        "publish, r2 as reader: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": [],
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "publish, r2": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","catalogue_published":true,"files_published":1,"files_reused":0,"tables":'
                '[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8e'
                'dc","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d"}\n'
            ),
            "stderr": "",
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
        },
        "publish, r2: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "publish, r2 legacy credentials": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","catalogue_published":false,"files_published":0,"files_reused":1,"tables":'
                '[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8e'
                'dc","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d"}\n'
            ),
            "stderr": "",
            "storage": [
                {
                    "backend": "r2",
                    "archive_root": None,
                    "settings": [
                        "AWS_ACCESS_KEY_ID",
                        "AWS_SECRET_ACCESS_KEY",
                        "DPL_S3_BUCKET",
                        "DPL_S3_ENDPOINT_URL",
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
                        "credential_names": ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"],
                        "least_privilege": False,
                        "legacy_settings": [
                            "DPL_S3_BUCKET",
                            "DPL_S3_ENDPOINT_URL",
                            "AWS_ACCESS_KEY_ID",
                            "AWS_SECRET_ACCESS_KEY",
                        ],
                        "sources": {
                            "bucket": "DPL_S3_BUCKET (process environment)",
                            "credentials": "AWS_ACCESS_KEY_ID (process environment)",
                            "endpoint": "DPL_S3_ENDPOINT_URL (process environment)",
                        },
                    },
                },
            ],
        },
        "publish, r2 legacy credentials: files": {
            "archive": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
        },
        "load, r2": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","path":"<work>/'
                "r2-cache/parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f22887"
                '34.parquet","postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"selected_columns":["year","value"],'
                '"size_bytes":338,"source_inputs":[{"dataset_id":"example","path":"datasets/'
                'example/raw/observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6'
                'df8bd43ba1801e646ac043","size_bytes":26}],"sources":[{"dataset_id":"example",'
                '"description":"Reviewed source values","license_name":"CC BY 4.0","license_url":'
                '"https://creativecommons.org/licenses/by/4.0/","metadata_url":"https://github.com/'
                "DiogoRibeiro7/data/blob/0123456789abcdef0123456789abcdef01234567/datasets/example/"
                'metadata.yaml","objects":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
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
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "remote": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
                    "parquet"
                ),
            ],
            "cache": [
                "catalog/v2/6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc.json",
                (
                    "parquet/v1/1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734."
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
    },
    "operations": {
        "register": [None, None, None, None, None],
        "conflicts": [
            "raised RegistryError: Research operation list is already defined.",
            "raised RegistryError: Research operation archive-generic is already defined.",
            "raised RegistryError: Research operation models is already defined.",
            "raised RegistryError: Research operation count is already defined.",
            "raised RegistryError: Research operation archive-example is already registered.",
            "raised RegistryError: Research operation models is already registered.",
        ],
        "tables": [["models"], ["archive-example", "archive-failing"], ["count"]],
        "report": {
            "exit": 0,
            "stdout": '{"models":["example"]}\n',
            "stderr": "",
            "calls": ["report"],
        },
        "report --apply": {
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
                "{models,list,search,archive-example,archive-failing,archive-generic,load,"
                "count}\nresearch-data: error: --apply is only for verified archival operations.\n"
            ),
            "calls": [],
        },
        "source": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","operation":"archive_plan","tables":[{"catalog_sha256":'
                '"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8edc","columns":'
                '[{"name":"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value",'
                '"nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","dataset_id":'
                '"example.observations","description":"Example annual observations","engine_'
                'version":"v2.0.1","first_year":null,"geographies":[],"geography_column":null,'
                '"grain":["year"],"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f4'
                '20f6082ba0ebd34c3e3","last_year":null,"layer":"silver","model_sql_sha256":null,'
                '"model_version":1,"parquet_sha256":"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6'
                'a0f14ec204f2288734","postgres_relation":null,"recipe_sha256":'
                '"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d761b854ea7f712fb","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":'
                '[{"dataset_id":"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d","writes":false}\n'
            ),
            "stderr": "",
            "calls": [["source", "archive-example", "example.x"]],
        },
        "source --apply": {
            "exit": 0,
            "stdout": (
                '{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8ed'
                'c","catalogue_published":true,"files_published":1,"files_reused":0,"tables":'
                '[{"catalog_sha256":"6657aa10e0399072437c3b64897872180a537b2d32c00623d78b3ad3d02b8e'
                'dc","columns":[{"name":"year","nullable":false,"type":"INTEGER","unit":null},'
                '{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],"curation_manifest_'
                'sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d",'
                '"dataset_id":"example.observations","description":"Example annual observations",'
                '"engine_version":"v2.0.1","first_year":null,"geographies":[],"geography_column":'
                'null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"1e0672be131ec561064c2440d9ceadf5cb235a9efa4ca6a0f14ec204f2288734","postgres_'
                'relation":null,"recipe_sha256":"4210f5012d17690ff5ced68e38369ea1b56871c82f4acd5d76'
                '1b854ea7f712fb","registry_catalog_sha256":'
                '"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081","registry_'
                'commit":"0123456789abcdef0123456789abcdef01234567","registry_repository":'
                '"DiogoRibeiro7/data","rows":2,"size_bytes":338,"source_inputs":[{"dataset_id":'
                '"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":'
                '"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409ff32e4d","year_column":'
                'null}],"vintage_sha256":"6fa04942da40f6f30bf8127bbc884a393db6cc52244fbccfdd6ca1409'
                'ff32e4d"}\n'
            ),
            "stderr": "",
            "calls": [["source", "archive-example", None]],
        },
        "failing source": {
            "exit": 1,
            "stdout": "",
            "stderr": (
                "Research data operation failed; check exact pins, model and archive access.\n"
            ),
            "calls": [],
        },
        "query": {
            "exit": 0,
            "stdout": '{"count":1,"store":true}\n',
            "stderr": "",
            "calls": [["query", "example.x"]],
        },
        "query, refused": {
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
                "{models,list,search,archive-example,archive-failing,archive-generic,load,"
                "count}\nresearch-data: error: Select a dataset.\n"
            ),
            "calls": [],
        },
        "an unknown option": {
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
                "{models,list,search,archive-example,archive-failing,archive-generic,load,"
                "count}\nresearch-data: error: unrecognized arguments: --unknown\n"
            ),
            "calls": [],
        },
    },
    "curated": {
        "checks": {
            "vintage_sha256 is the curation manifest": True,
            "the curation manifest is the receipt's original bytes": True,
            "the engine is DuckDB's version()": True,
            "the candidate is the curated artifact": True,
            "the plan names the catalogue": True,
            "the publication names the catalogue": True,
        },
        "manifest keys": [
            "catalog_sha256",
            "engine_version",
            "family",
            "inventory_sha256",
            "recipe_sha256",
            "registry",
            "schema_version",
            "tables",
            "vintage_sha256",
            "sources",
        ],
        "manifest": {
            "catalog_sha256": "8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081",
            "engine_version": "<SELECT version()>",
            "family": "generic-silver",
            "inventory_sha256": "363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3",
            "recipe_sha256": "d96faa086dbd5f5771e7ca7d9cb7941f4628093683536360522f0a81bf501710",
            "registry": {
                "commit": "0123456789abcdef0123456789abcdef01234567",
                "repository": "DiogoRibeiro7/data",
            },
            "schema_version": 2,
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
                }
            ],
            "tables": [
                {
                    "artifact": "parquet/<parquet>.parquet",
                    "columns": [
                        {"name": "year", "nullable": False, "type": "INTEGER"},
                        {"name": "value", "nullable": True, "type": "DOUBLE"},
                    ],
                    "dataset_id": "example.observations",
                    "format": "csv",
                    "grain": ["year"],
                    "layer": "silver",
                    "model_version": 1,
                    "parquet_sha256": "<parquet>",
                    "rows": 2,
                    "size_bytes": "<size of parquet>",
                    "sources": [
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
            "vintage_sha256": "<curation manifest>",
        },
        "plan": {"exit": 0, "stderr": ""},
        "publication": {"exit": 0, "stderr": ""},
        "archive": ["catalog/v2/<catalogue>.json", "parquet/v1/<parquet>.parquet"],
        "with DuckDB 2.0.1": {
            "curation manifest": "17c366666f6eece1bc9fc4647375a7f75be5c056366bdb8d7b63ab5068797c6f",
            "parquet": "837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95",
            "catalog_sha256": "a17d8d576f0e84c56e42ccc49cdadc4baafd8ed0a1729632cb3b76a88da98a65",
            "manifest": (
                '{"catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd0908'
                '1","engine_version":"v2.0.1","family":"generic-silver","inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","recipe_'
                'sha256":"d96faa086dbd5f5771e7ca7d9cb7941f4628093683536360522f0a81bf501710",'
                '"registry":{"commit":"0123456789abcdef0123456789abcdef01234567","repository":'
                '"DiogoRibeiro7/data"},"schema_version":2,"sources":[{"dataset_id":"example",'
                '"description":"Reviewed source values","license_name":"CC BY 4.0","license_url":'
                '"https://creativecommons.org/licenses/by/4.0/","metadata_url":"https://github.com/'
                "DiogoRibeiro7/data/blob/0123456789abcdef0123456789abcdef01234567/datasets/example/"
                'metadata.yaml","redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"tables":[{"artifact":"parquet/'
                '837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95.parquet",'
                '"columns":[{"name":"year","nullable":false,"type":"INTEGER"},{"name":"value",'
                '"nullable":true,"type":"DOUBLE"}],"dataset_id":"example.observations","format":'
                '"csv","grain":["year"],"layer":"silver","model_version":1,"parquet_sha256":'
                '"837de8b1d4da1f4bef74112a63d20f272dbac65c0c2f7eedbdf9389cd6974a95","rows":2,"size_'
                'bytes":355,"sources":[{"dataset_id":"example","path":"datasets/example/raw/'
                'observations.csv","sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba180'
                '1e646ac043","size_bytes":26}]}],"vintage_sha256":'
                '"17c366666f6eece1bc9fc4647375a7f75be5c056366bdb8d7b63ab5068797c6f"}\n'
            ),
            "plan": (
                '{"catalog_sha256":"<catalogue>","operation":"archive_plan","tables":[{"catalog_'
                'sha256":"<catalogue>","columns":[{"name":"year","nullable":false,"type":"INTEGER",'
                '"unit":null},{"name":"value","nullable":true,"type":"DOUBLE","unit":null}],'
                '"curation_manifest_sha256":"<curation manifest>","dataset_id":"example.'
                'observations","description":"Example annual observations","engine_version":"v2.0.'
                '1","first_year":null,"geographies":[],"geography_column":null,"grain":["year"],'
                '"inventory_sha256":"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3'
                'e3","last_year":null,"layer":"silver","model_sql_sha256":null,"model_version":1,'
                '"parquet_sha256":"<parquet>","postgres_relation":null,"recipe_sha256":'
                '"d96faa086dbd5f5771e7ca7d9cb7941f4628093683536360522f0a81bf501710","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"size_bytes":355,"source_inputs":'
                '[{"dataset_id":"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":"<curation '
                'manifest>","year_column":null}],"vintage_sha256":"<curation manifest>","writes":'
                "false}\n"
            ),
            "publication": (
                '{"catalog_sha256":"<catalogue>","catalogue_published":true,"files_published":1,'
                '"files_reused":0,"tables":[{"catalog_sha256":"<catalogue>","columns":[{"name":'
                '"year","nullable":false,"type":"INTEGER","unit":null},{"name":"value","nullable":'
                'true,"type":"DOUBLE","unit":null}],"curation_manifest_sha256":"<curation '
                'manifest>","dataset_id":"example.observations","description":"Example annual '
                'observations","engine_version":"v2.0.1","first_year":null,"geographies":[],'
                '"geography_column":null,"grain":["year"],"inventory_sha256":'
                '"363adbd22b26a1f795400d2fd3333e46faad2b49286f420f6082ba0ebd34c3e3","last_year":'
                'null,"layer":"silver","model_sql_sha256":null,"model_version":1,"parquet_sha256":'
                '"<parquet>","postgres_relation":null,"recipe_sha256":'
                '"d96faa086dbd5f5771e7ca7d9cb7941f4628093683536360522f0a81bf501710","registry_'
                'catalog_sha256":"8c6d43b18026b982aefc5737d8ab5f39c11dff1303cde82a5891e7205cd09081"'
                ',"registry_commit":"0123456789abcdef0123456789abcdef01234567","registry_'
                'repository":"DiogoRibeiro7/data","rows":2,"size_bytes":355,"source_inputs":'
                '[{"dataset_id":"example","path":"datasets/example/raw/observations.csv","sha256":'
                '"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_bytes":'
                '26}],"sources":[{"dataset_id":"example","description":"Reviewed source values",'
                '"license_name":"CC BY 4.0","license_url":"https://creativecommons.org/licenses/by/'
                '4.0/","metadata_url":"https://github.com/DiogoRibeiro7/data/blob/'
                '0123456789abcdef0123456789abcdef01234567/datasets/example/metadata.yaml",'
                '"objects":[{"dataset_id":"example","path":"datasets/example/raw/observations.csv",'
                '"sha256":"c5d3be5e75e0cfbbbd77bf11931db6c81dc6b42aa6df8bd43ba1801e646ac043","size_'
                'bytes":26}],"redistribution":"allowed","registry_commit":'
                '"0123456789abcdef0123456789abcdef01234567","source":{"publisher":"Example '
                'publisher","snapshot":"2021","url":"https://example.org/source"},"title":"Example '
                'annual observations"}],"state":"archived_parquet","vintage_sha256":"<curation '
                'manifest>","year_column":null}],"vintage_sha256":"<curation manifest>"}\n'
            ),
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
    LocalBlobStore=LocalBlobStore,
    fixtures=FIXTURES,
)
SCENARIOS = scenarios()
NEEDS_DUCKDB = frozenset(
    {"prepared", "published", "preparation", "command", "operations", "curated"}
)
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
