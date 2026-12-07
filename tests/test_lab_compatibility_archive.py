"""Byte-equality of the archive registry, the v1 catalogue and the v1 models with data-platform-lab.

A catalogue's identity is the SHA-256 of its canonical manifest bytes, and every v1 manifest is
checked against the registered v1 model definitions. The canonical JSON encoding, the catalogue
and artifact keys, manifest validation and its messages, ``TableEntry.describe()``, the
``publish_catalogue`` report and the objects it writes and reads, the verified cache (its paths
and ``.research-`` temporary files), the registry's behaviour and the v1 model definitions with
their columns and units must not change when the lab starts importing these modules from here:
published catalogues, article pins and caches depend on them. Every expected value below was
computed by running the scenario code in this file against the lab's own modules at
``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``, with DataExcept 1.2.0, DuckDB 2.0.1
and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen here.

The v1 catalogue in ``tests/fixtures/archive_v1`` (one manifest and its three Parquet files) was
produced at the same commit by the lab's own ``from_ons`` and ``publish_catalogue`` on the lab's
synthetic ONS test fixture, with Git dates fixed so that it can be reproduced. It holds no data
from a deployed archive. Its bytes are only re-verified here, never regenerated, so its digests
need no DuckDB version guard. All other inputs are neutral examples.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import fields, replace
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore

from data_platform_lakehouse.archive import catalogue, models_v1, registry

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "archive_v1"


# Scenario code. It was run against the lab's research/catalog.py, research/registry.py and
# research/definitions.py, with the lab's own LocalBlobStore and S3BlobStore, at SOURCE_COMMIT to
# compute FROZEN, and the tests below run it, unchanged, against this package's modules.
# ``subject`` names the modules and classes under test and the fixture directory; ``work`` is an
# empty directory. S3 is an in-memory client that logs every request. Results hold no absolute
# path, and a description's columns are shown as a marker when they equal ``registry.columns``,
# whose output is frozen once per definition.

IDENTITY = "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
GEOGRAPHY_YEAR = "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970"
BUCKET = "example-bucket"
PREFIX = "example-prefix"
COLUMNS = "<registry.columns(definition)>"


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


def _kind(function: Callable[[], Any]) -> str:
    """Only whether ``function`` returned, or the type it raised (for messages Python owns)."""
    try:
        function()
    except Exception as error:
        return f"raised {type(error).__name__}"
    return "returned"


def _described(subject: Any, value: dict[str, Any], definition: Any) -> dict[str, Any]:
    shown = dict(value)
    if shown["columns"] == subject.registry.columns(definition):
        shown["columns"] = COLUMNS
    return shown


def _entry(subject: Any, entry: Any) -> dict[str, Any]:
    return _described(subject, entry.describe(), entry.definition)


def _report(subject: Any, report: dict[str, Any]) -> dict[str, Any]:
    """A publication report; its tables by a marker when they describe the fixture's entries."""
    parsed = subject.catalogue.parse_manifest(_raw(subject), IDENTITY)
    if report["tables"] == [entry.describe() for entry in parsed]:
        return {**report, "tables": "<describe() of each entry of the fixture manifest>"}
    return report


def _resolved(subject: Any, resolved: Any, root: Path) -> dict[str, Any]:
    """``ResolvedDataset.describe()``: what it adds to its entry's, with a relative path."""
    shown = resolved.describe()
    described = resolved.entry.describe()
    return {
        "dataset_id": shown["dataset_id"],
        "starts with the entry's description": list(shown.items())[: len(described)]
        == list(described.items()),
        "added keys": list(shown)[len(described) :],
        "path": Path(shown["path"]).relative_to(root).as_posix(),
        "selected_columns": shown["selected_columns"],
    }


def _files(root: Path) -> list[list[Any]]:
    """Every file under ``root``: its relative path and size."""
    return sorted(
        [path.relative_to(root).as_posix(), path.stat().st_size]
        for path in root.rglob("*")
        if path.is_file()
    )


def _raw(subject: Any) -> bytes:
    return Path(subject.fixture, f"catalog/v1/{IDENTITY}.json").read_bytes()


def _parquet(subject: Any, digest: str) -> Path:
    return Path(subject.fixture, f"parquet/v1/{digest}.parquet")


def _candidates(subject: Any) -> tuple[dict[str, Any], tuple[Any, ...]]:
    manifest = json.loads(_raw(subject))
    candidates = tuple(
        subject.catalogue.Candidate(table, _parquet(subject, table["parquet_sha256"]))
        for table in manifest["tables"]
    )
    return manifest, candidates


def _published(subject: Any, root: Path) -> Any:
    store = subject.LocalBlobStore(root)
    subject.catalogue.publish_catalogue(store, *_candidates(subject))
    return store


@contextmanager
def _swapped(module: Any, **values: Any) -> Iterator[None]:
    saved = {name: getattr(module, name) for name in values}
    for name, value in values.items():
        setattr(module, name, value)
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(module, name, value)


class _NotFound(Exception):
    def __init__(self) -> None:
        super().__init__("Not Found")
        self.response = {"Error": {"Code": "404"}}


class _Body:
    def __init__(self, payload: bytes, log: list[str]) -> None:
        self.payload = payload
        self.log = log

    def read(self, size: int = -1) -> bytes:
        self.log.append(f"read({size})")
        return self.payload if size < 0 else self.payload[:size]

    def close(self) -> None:
        self.log.append("close()")


class _S3:
    """An in-memory S3 client that logs every request; ``short`` truncates every body."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.log: list[str] = []
        self.short = 0

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.log.append(f"put_object({kwargs['Bucket']}, {kwargs['Key']}, {len(kwargs['Body'])})")
        self.objects[kwargs["Key"]] = kwargs["Body"]
        return {}

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        self.log.append(f"get_object({kwargs['Bucket']}, {kwargs['Key']})")
        if kwargs["Key"] not in self.objects:
            raise _NotFound()
        payload = self.objects[kwargs["Key"]]
        body = _Body(payload[: len(payload) - self.short], self.log)
        return {"Body": body, "ContentLength": len(payload)}

    def head_object(self, **kwargs: Any) -> dict[str, Any]:
        self.log.append(f"head_object({kwargs['Bucket']}, {kwargs['Key']})")
        if kwargs["Key"] not in self.objects:
            raise _NotFound()
        return {"ContentLength": len(self.objects[kwargs["Key"]])}

    def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
        self.log.append(f"list_objects_v2({kwargs['Bucket']}, {kwargs['Prefix']})")
        keys = sorted(key for key in self.objects if key.startswith(kwargs["Prefix"]))
        contents = [{"Key": key, "Size": len(self.objects[key])} for key in keys]
        return {"Contents": contents, "IsTruncated": False}

    def take(self) -> list[str]:
        taken, self.log[:] = list(self.log), []
        return taken


CANONICAL: dict[str, object] = {
    "empty object": {},
    "sorted keys and separators": {
        "b": 1,
        "a": [1, 2.5, None, True, False],
        "c": {"z": "", "y": []},
    },
    "unicode": {"name": "Zürich £ é ñ 日本", "escaped": 'quote " backslash \\ tab \t'},
    "list": [3, 2, 1],
    "string": "plain",
    "integer": 10**20,
    "floats": [1.0, 0.1, 1e20, 1e-7, -0.0, 123456789.125],
}
UNIT_PROBES = (
    "nominal_gdp_usd",
    "gdp_ppp_intl_dollars",
    "real_gdp_2015_usd",
    "population",
    "nominal_gdp_per_capita_usd",
    "gdp_ppp_per_capita_intl_dollars",
    "real_gdp_per_capita_2015_usd",
    "unallocated_pct_gdp",
    "residual_pct_total",
    "gva_share_pct",
    "nominal_gva_million_eur",
    "total_nominal_gva_million_eur",
    "reported_total_gva",
    "observed_sector_sum",
    "real_gva_clv2020_million_eur",
    "hours_thousand",
    "real_gva_per_hour_eur",
    "source_decimals",
    "source_position",
    "value",
    "lci_95_gbp",
    "uci_95_gbp",
    "expected_sectors",
    "partition_rows",
    "observed_sectors",
    "year",
    "pay_year",
    "previous_year",
    "YEAR",
    "agriculture_pct_gdp",
    "pct_gdp",
    "real_gdp_yoy_pct",
    "yoy_nominal_pct",
    "yoy_pct",
    "hhi",
    "hhi_four_sectors",
    "effective_",
    "effective_four_sectors",
    "produced_capital_pc",
    "_pc",
    "real_wealth_pc_chained_2019_usd",
    "weekly_pay_gbp",
    "median_area_weekly_pay_gbp",
    "previous_weekly_pay_gbp",
    "indicators_observed",
    "areas_total",
    "indicators",
    "areas",
    "values",
    "country_iso3",
    "registry_commit",
    "",
)
IDENTITIES: tuple[object, ...] = (
    "0" * 64,
    "0123456789abcdef" * 4,
    IDENTITY,
    "latest",
    "A" * 64,
    "a" * 63,
    "a" * 65,
    "g" * 64,
    " " + "a" * 63,
    "",
    None,
    7,
)


def encoding(subject: Any, work: Path) -> dict[str, Any]:
    """``canonical`` bytes, ``sha256`` and the fixture manifest's identity."""
    c = subject.catalogue
    raw = _raw(subject)
    result: dict[str, Any] = {
        name: c.canonical(value).decode("utf-8") for name, value in CANONICAL.items()
    }
    result["not a number"] = _kind(lambda: c.canonical(float("nan")))
    result["not serialisable"] = _kind(lambda: c.canonical({1, 2}))
    result["sha256 of no bytes"] = c.sha256(b"")
    result["sha256 of the canonical empty object"] = c.sha256(c.canonical({}))
    result["fixture manifest is canonical"] = c.canonical(json.loads(raw)) == raw
    result["fixture manifest identity"] = c.sha256(raw)
    result["fixture manifest size"] = len(raw)
    return result


def constants(subject: Any, work: Path) -> dict[str, Any]:
    """Prefixes, budgets and patterns."""
    c = subject.catalogue
    names = (
        "HASH",
        "COMMIT",
        "CATALOG_PREFIX",
        "GENERIC_CATALOG_PREFIX",
        "DATASET_ID",
        "COLUMN_NAME",
        "ARTIFACT_PREFIX",
        "MAX_MANIFEST",
        "MAX_ARTIFACT",
        "MAX_CATALOGUES",
    )
    return {name: getattr(getattr(c, name), "pattern", getattr(c, name)) for name in names} | {
        "ResearchDataError bases": [base.__name__ for base in c.ResearchDataError.__mro__]
    }


def keys(subject: Any, work: Path) -> dict[str, Any]:
    """Catalogue keys (v1 and v2 namespaces) and artifact keys, or the refusal."""
    c = subject.catalogue
    return {
        repr(identity): {
            "catalogue": _outcome(partial(c._catalog_key, identity)),
            "generic catalogue": _outcome(partial(c._catalog_key, identity, generic=True)),
            "artifact": _outcome(partial(c._artifact_key, identity)),
            "hash_value": _outcome(partial(c.hash_value, identity)),
        }
        for identity in IDENTITIES
    }


def describe_models(registry: Any) -> list[dict[str, object]]:
    """The lab's ``describe_models`` (research/definitions.py:193-210), over the registry."""
    return [
        {
            "dataset_id": item.dataset_id,
            "model_version": 1,
            "layer": item.layer,
            "description": item.description,
            "grain": list(item.grain),
            "columns": registry.columns(item),
            "source_dataset_ids": list(item.sources),
            "year_column": item.year_column,
            "geography_column": item.geography_column,
            "postgres_relation": item.postgres_relation,
            "state": "model_defined",
        }
        for item in sorted(registry.definitions().values(), key=lambda value: value.dataset_id)
    ]


def models(subject: Any, work: Path) -> dict[str, Any]:
    """The registered v1 definitions: order, names, columns with units, and their descriptions."""
    r, c = subject.registry, subject.catalogue
    definitions = r.definitions()
    described = describe_models(r)
    observations = definitions["ons-pay.observations"]
    return {
        "dataset ids": list(definitions),
        "names": {key: item.name for key, item in definitions.items()},
        "definition fields": [field.name for field in fields(r.Definition)],
        "columns": {key: r.columns(item) for key, item in definitions.items()},
        "describe_models": [
            _described(subject, item, definitions[str(item["dataset_id"])]) for item in described
        ],
        "describe_models sha256": c.sha256(c.canonical(described)),
        "units": {name: subject.unit(name) for name in UNIT_PROBES},
        "columns of an unregistered definition": r.columns(
            replace(observations, description="changed")
        ),
        "columns of an unknown dataset": r.columns(
            replace(observations, dataset_id="example-family.table")
        ),
    }


def registration(subject: Any, work: Path) -> dict[str, Any]:
    """The registry on its own: empty, registered, re-registered and conflicting definitions."""
    r = subject.registry
    example = r.Definition(
        "example.table", "silver", "Example", (("id", "BIGINT"),), ("id",), None, None, ("ex",)
    )
    installed = r.definitions()
    first = next(iter(installed.values()))
    result: dict[str, Any] = {
        "same definitions again": _outcome(
            lambda: r.register_definitions(installed.values(), unit=subject.unit)
        ),
        "changed description": _outcome(
            lambda: r.register_definitions([replace(first, description="x")], unit=subject.unit)
        ),
        "another unit resolver": _outcome(
            lambda: r.register_definitions([first], unit=lambda name: None)
        ),
        "conflict within one call": _outcome(
            lambda: r.register_definitions(
                [example, replace(example, layer="gold")], unit=subject.unit
            )
        ),
        "nothing registered by a conflict": "example.table" in r.definitions(),
    }
    model_point = type(r.MODELS)("scenario models")
    with _swapped(r, MODELS=model_point, _definitions={}, _units={}):
        result["empty registry"] = _outcome(lambda: dict(r.definitions()))
        result["columns while empty"] = r.columns(example)
        model_point.add_loader(lambda: r.register_definitions([example], unit=lambda name: "count"))
        result["after a loader"] = _outcome(lambda: list(r.definitions()))
        result["columns once registered"] = r.columns(example)
        result["read-only snapshot"] = _kind(lambda: r.definitions().__setitem__("x", example))
        result["name"] = example.name
    result["restored"] = list(r.definitions()) == list(installed)
    return result


def manifest(subject: Any, work: Path) -> dict[str, Any]:
    """The fixture v1 manifest: every ``TableEntry.describe()`` and the pins it gives."""
    c = subject.catalogue
    entries = c.parse_manifest(_raw(subject), IDENTITY)
    return {
        "entries": [_entry(subject, entry) for entry in entries],
        "generic details": [entry.generic_details for entry in entries],
        "pins": [
            {
                "dataset_id": pin.dataset_id,
                "catalog_sha256": pin.catalog_sha256,
                "parquet_sha256": pin.parquet_sha256,
                "columns": pin.columns,
            }
            for pin in (entry.pin() for entry in entries)
        ],
        "pin with columns": _outcome(lambda: entries[0].pin(("geography", "pay_year")).columns),
        "pin with an unknown column": _outcome(lambda: entries[0].pin(("area_code",))),
    }


def _gdp_manifest(subject: Any) -> dict[str, Any]:
    """A synthetic v1 manifest of the gdp-resilience family, built from the registered models."""
    r, c = subject.registry, subject.catalogue
    definitions = {
        key: item for key, item in r.definitions().items() if key.startswith("gdp-resilience.")
    }
    source_ids = sorted({source for item in definitions.values() for source in item.sources})
    return {
        "schema_version": 1,
        "family": "gdp-resilience",
        "vintage_sha256": "3" * 64,
        "sources": [
            {
                "dataset_id": source,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "manifest_sha256": c.sha256(source.encode()),
                "source": {
                    "publisher": "Example publisher",
                    "url": "https://example.org/data",
                    "snapshot": "example",
                    "retrieved_at": "2026-01-01",
                },
                "citation": "Example citation",
                "license_name": "CC BY 4.0",
                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                "objects": [{"path": f"datasets/{source}/raw/data.csv", "sha256": "2" * 64}],
            }
            for source in source_ids
        ],
        "sql_sha256": {
            item.name: c.sha256(item.name.encode())
            for item in definitions.values()
            if item.layer == "gold"
        },
        "tables": [
            {
                "dataset_id": key,
                "parquet_sha256": c.sha256(key.encode()),
                "size_bytes": 100 + index,
                "rows": 10 + index,
                "first_year": 2000,
                "last_year": 2010 + index,
                "geographies": ["AAA", "BBB"],
                "columns": r.columns(item),
                "grain": list(item.grain),
            }
            for index, (key, item) in enumerate(sorted(definitions.items()))
        ],
    }


def gdp_manifest(subject: Any, work: Path) -> dict[str, Any]:
    """A gdp-resilience manifest: model SQL fingerprints, gold relations and source pins."""
    c = subject.catalogue
    document = _gdp_manifest(subject)
    raw = c.canonical(document)
    entries = c.parse_manifest(raw, c.sha256(raw))
    without_sql = copy.deepcopy(document)
    without_sql["sql_sha256"].popitem()
    raw_without_sql = c.canonical(without_sql)

    def shown(entry: Any) -> dict[str, Any]:
        # The sources are the manifest's own, selected by the definition's source IDs.
        described = _entry(subject, entry)
        sources = described.pop("sources")
        described["sources are the manifest's"] = all(
            source in document["sources"] for source in sources
        )
        described["source dataset ids"] = [source["dataset_id"] for source in sources]
        return described

    return {
        "identity": c.sha256(raw),
        "entries": [shown(entry) for entry in entries],
        "missing model SQL fingerprint": _outcome(
            lambda: c.parse_manifest(raw_without_sql, c.sha256(raw_without_sql))
        ),
    }


def _source(document: dict[str, Any]) -> dict[str, Any]:
    source: dict[str, Any] = document["sources"][0]
    return source


def _table(document: dict[str, Any], index: int = 0) -> dict[str, Any]:
    table: dict[str, Any] = document["tables"][index]
    return table


def _set(path: Callable[[dict[str, Any]], dict[str, Any]], key: str, value: Any) -> Any:
    def mutate(document: dict[str, Any]) -> None:
        path(document)[key] = value

    return mutate


def _delete(path: Callable[[dict[str, Any]], dict[str, Any]], key: str) -> Any:
    def mutate(document: dict[str, Any]) -> None:
        del path(document)[key]

    return mutate


def _top(document: dict[str, Any]) -> dict[str, Any]:
    return document


def _provider(document: dict[str, Any]) -> dict[str, Any]:
    provider: dict[str, Any] = _source(document)["source"]
    return provider


def _object(document: dict[str, Any]) -> dict[str, Any]:
    item: dict[str, Any] = _source(document)["objects"][0]
    return item


def _empty_table(document: dict[str, Any]) -> None:
    _table(document).update(rows=0, first_year=None, last_year=None, geographies=[])


RAW = "datasets/ons-gross-median-weekly-pay/raw"
MUTATIONS: dict[str, Callable[[dict[str, Any]], object]] = {
    "unchanged": lambda document: None,
    "extra top-level field": _set(_top, "extra", 1),
    "missing tables": _delete(_top, "tables"),
    "schema version true": _set(_top, "schema_version", True),
    "schema version 1.0": _set(_top, "schema_version", 1.0),
    "schema version text": _set(_top, "schema_version", "1"),
    "schema version 9": _set(_top, "schema_version", 9),
    "schema version missing": _delete(_top, "schema_version"),
    "family empty": _set(_top, "family", ""),
    "family blank": _set(_top, "family", "   "),
    "family not text": _set(_top, "family", 7),
    "family unknown": _set(_top, "family", "example-family"),
    "family prefix only": _set(_top, "family", "ons"),
    "vintage not a hash": _set(_top, "vintage_sha256", "latest"),
    "sources not a list": _set(_top, "sources", {}),
    "sources empty": _set(_top, "sources", []),
    "source not an object": _set(_top, "sources", ["source"]),
    "source with an extra field": _set(_source, "extra", 1),
    "source without citation": _delete(_source, "citation"),
    "source of another dataset": _set(_source, "dataset_id", "example-dataset"),
    "registry commit short": _set(_source, "registry_commit", "abc1234"),
    "registry commit upper case": _set(_source, "registry_commit", "ABCDEF0123" * 4),
    "registry commit not text": _set(_source, "registry_commit", 7),
    "source manifest not a hash": _set(_source, "manifest_sha256", "f" * 63),
    "citation blank": _set(_source, "citation", "  "),
    "licence name too long": _set(_source, "license_name", "x" * 16_385),
    "licence name at the limit": _set(_source, "license_name", "x" * 16_384),
    "provider attribution without url": _delete(_provider, "url"),
    "provider attribution with an extra field": _set(_provider, "extra", "x"),
    "provider snapshot blank": _set(_provider, "snapshot", " "),
    "provider not an object": _set(_source, "source", "ONS"),
    "objects empty": _set(_source, "objects", []),
    "objects not a list": _set(_source, "objects", {}),
    "object with an extra field": _set(_object, "size", 1),
    "object path of another dataset": _set(_object, "path", "datasets/other/raw/data.csv"),
    "object path outside raw": _set(_object, "path", "datasets/ons-gross-median-weekly-pay/x"),
    "object path traversal": _set(_object, "path", f"{RAW}/../data.csv"),
    "object path current directory": _set(_object, "path", f"{RAW}/./data.csv"),
    "object path empty part": _set(_object, "path", f"{RAW}//data.csv"),
    "object path backslash": _set(_object, "path", f"{RAW}/sub\\data.csv"),
    "object path nested": _set(_object, "path", f"{RAW}/sub/data.csv"),
    "object hash invalid": _set(_object, "sha256", "latest"),
    "objects duplicated": lambda document: _source(document)["objects"].append(_object(document)),
    "model SQL fingerprints for ons-pay": _set(_top, "sql_sha256", {"geography_year": "0" * 64}),
    "model SQL fingerprints not an object": _set(_top, "sql_sha256", []),
    "tables not a list": _set(_top, "tables", {}),
    "table missing": lambda document: document["tables"].pop(),
    "table duplicated": lambda document: document["tables"].__setitem__(2, _table(document)),
    "table not an object": lambda document: document["tables"].__setitem__(0, []),
    "table with an extra field": _set(_table, "extra", 1),
    "table without grain": _delete(_table, "grain"),
    "column unit differs": lambda document: _table(document)["columns"][0].update(unit="count"),
    "column type differs": lambda document: _table(document)["columns"][0].update(type="TEXT"),
    "columns reordered": lambda document: _table(document)["columns"].reverse(),
    "grain reordered": lambda document: _table(document)["grain"].reverse(),
    "rows negative": _set(_table, "rows", -1),
    "rows boolean": _set(_table, "rows", True),
    "rows above the limit": _set(_table, "rows", 2_000_001),
    "rows at the limit": _set(_table, "rows", 2_000_000),
    "size zero": _set(_table, "size_bytes", 0),
    "size above the artifact budget": _set(_table, "size_bytes", 64 * 1024 * 1024 + 1),
    "size as a float": _set(_table, "size_bytes", 2427.0),
    "empty table without coverage": _empty_table,
    "empty table with years": _set(_table, "rows", 0),
    "empty table with geographies": lambda document: _table(document).update(
        rows=0, first_year=None, last_year=None
    ),
    "first year too early": _set(_table, "first_year", 1799),
    "first year missing": _set(_table, "first_year", None),
    "last year before first": _set(_table, "last_year", 2021),
    "last year too late": _set(_table, "last_year", 2201),
    "geographies unsorted": lambda document: _table(document)["geographies"].reverse(),
    "geographies duplicated": lambda document: _table(document)["geographies"].append("Region"),
    "geography empty": _set(_table, "geographies", ["", "Region"]),
    "geography too long": _set(_table, "geographies", ["x" * 257]),
    "geography not text": _set(_table, "geographies", [7]),
    "geographies not a list": _set(_table, "geographies", "Region"),
    "geographies missing": _set(_table, "geographies", []),
    "parquet hash invalid": _set(_table, "parquet_sha256", "F" * 64),
}


def manifest_validation(subject: Any, work: Path) -> dict[str, Any]:
    """``parse_manifest`` on canonical variants of the fixture manifest, and on other bytes."""
    c = subject.catalogue
    raw = _raw(subject)
    original = json.loads(raw)

    def parsed(payload: bytes, identity: str | None = None) -> Any:
        entries = c.parse_manifest(payload, c.sha256(payload) if identity is None else identity)
        return [entry.definition.dataset_id for entry in entries]

    result: dict[str, Any] = {}
    for name, mutate in MUTATIONS.items():
        document = copy.deepcopy(original)
        mutate(document)
        result[name] = _outcome(partial(parsed, c.canonical(document)))
    result["checksum differs"] = _outcome(lambda: parsed(raw + b" ", IDENTITY))
    result["identity not a hash"] = _outcome(lambda: parsed(raw, "latest"))
    result["above the byte budget"] = _outcome(lambda: parsed(b" " * (1024 * 1024 + 1)))
    result["not canonical"] = _outcome(lambda: parsed(json.dumps(original, indent=1).encode()))
    result["not an object"] = _outcome(lambda: parsed(c.canonical([original])))
    result["not JSON"] = _kind(lambda: parsed(b"not json\n"))
    return result


PIN_CASES: dict[str, tuple[str, str, str, tuple[str, ...]]] = {
    "whole table": ("ons-pay.geography_year", IDENTITY, GEOGRAPHY_YEAR, ()),
    "columns": ("ons-pay.geography_year", IDENTITY, GEOGRAPHY_YEAR, ("geography", "pay_year")),
    "unknown column": ("ons-pay.geography_year", IDENTITY, GEOGRAPHY_YEAR, ("area_code",)),
    "duplicated column": ("ons-pay.geography_year", IDENTITY, GEOGRAPHY_YEAR, ("pay_year",) * 2),
    "invalid column name": ("ons-pay.geography_year", IDENTITY, GEOGRAPHY_YEAR, ("1st",)),
    "unknown ons-pay table": ("ons-pay.unknown", IDENTITY, GEOGRAPHY_YEAR, ()),
    "unknown gdp-resilience table": ("gdp-resilience.unknown", IDENTITY, GEOGRAPHY_YEAR, ()),
    "other family": ("example-family.table", IDENTITY, GEOGRAPHY_YEAR, ("anything",)),
    "upper-case family": ("Ons-pay.geography_year", IDENTITY, GEOGRAPHY_YEAR, ()),
    "no table": ("ons-pay", IDENTITY, GEOGRAPHY_YEAR, ()),
    "table with a hyphen": ("ons-pay.geography-year", IDENTITY, GEOGRAPHY_YEAR, ()),
    "catalogue not a hash": ("ons-pay.geography_year", "latest", GEOGRAPHY_YEAR, ()),
    "parquet not a hash": ("ons-pay.geography_year", IDENTITY, GEOGRAPHY_YEAR.upper(), ()),
}


def pins(subject: Any, work: Path) -> dict[str, Any]:
    """``DatasetPin.validate`` on valid and invalid pins."""
    c = subject.catalogue
    return {name: _outcome(c.DatasetPin(*case).validate) for name, case in PIN_CASES.items()}


def publication(subject: Any, work: Path) -> dict[str, Any]:
    """``publish_catalogue`` into a local archive: the reports and the objects written."""
    c = subject.catalogue
    store = subject.LocalBlobStore(work / "archive")
    manifest, candidates = _candidates(subject)
    first = _report(subject, c.publish_catalogue(store, manifest, candidates))
    second = _report(subject, c.publish_catalogue(store, manifest, candidates))
    if second["tables"] == first["tables"]:
        second["tables"] = "as in the first report"
    return {
        "first report": first,
        "second report": second,
        "objects": [[item.key, item.size_bytes] for item in store.list_objects()],
        "each object is named by its SHA-256": [
            item.key.rsplit("/", 1)[1].split(".")[0] == c.sha256(store.get_bytes(item.key))
            for item in store.list_objects()
        ],
    }


def publication_refusals(subject: Any, work: Path) -> dict[str, Any]:
    """Every refusal of ``publish_catalogue``, and what each one left in a fresh archive."""
    c = subject.catalogue
    manifest, candidates = _candidates(subject)
    changed = work / "changed.parquet"
    changed.write_bytes(candidates[0].path.read_bytes() + b"x")
    flipped = work / "flipped.parquet"
    payload = bytearray(candidates[0].path.read_bytes())
    payload[100] ^= 1
    flipped.write_bytes(bytes(payload))
    artifact = c._artifact_key(manifest["tables"][0]["parquet_sha256"])
    invalid = copy.deepcopy(manifest)
    invalid["extra"] = 1
    recounted = c.Candidate({**candidates[0].metadata, "rows": 6}, candidates[0].path)
    cases: dict[str, tuple[dict[str, Any], tuple[Any, ...], dict[str, bytes]]] = {
        "candidate missing": (manifest, candidates[:-1], {}),
        "candidates reordered": (manifest, candidates[::-1], {}),
        "candidate metadata differs": (manifest, (recounted, *candidates[1:]), {}),
        "candidate bytes appended": (
            manifest,
            (c.Candidate(candidates[0].metadata, changed), *candidates[1:]),
            {},
        ),
        "candidate bytes changed": (
            manifest,
            (c.Candidate(candidates[0].metadata, flipped), *candidates[1:]),
            {},
        ),
        "candidate is a directory": (
            manifest,
            (c.Candidate(candidates[0].metadata, work), *candidates[1:]),
            {},
        ),
        "existing artifact differs": (manifest, candidates, {artifact: b"other"}),
        "existing catalogue differs": (
            manifest,
            candidates,
            {f"catalog/v1/{IDENTITY}.json": b"other"},
        ),
        "existing catalogue in place": (
            manifest,
            candidates,
            {f"catalog/v1/{IDENTITY}.json": _raw(subject)},
        ),
        "invalid manifest": (invalid, candidates, {}),
    }

    def publish(store: Any, document: dict[str, Any], items: tuple[Any, ...]) -> list[Any]:
        report = c.publish_catalogue(store, document, items)
        return [report["files_published"], report["files_reused"], report["catalogue_published"]]

    result: dict[str, Any] = {}
    for index, (name, (document, items, existing)) in enumerate(cases.items()):
        store = subject.LocalBlobStore(work / f"archive-{index}")
        for key, value in existing.items():
            store.put_bytes(key, value)
        result[name] = {
            "outcome": _outcome(partial(publish, store, document, items)),
            "objects": [[item.key, item.size_bytes] for item in store.list_objects()],
        }
    return result


def s3_archive(subject: Any, work: Path) -> dict[str, Any]:
    """Every S3 request of publication, discovery and loading, and the bounded reads."""
    c = subject.catalogue
    client = _S3()
    store = subject.S3BlobStore(client, BUCKET, key_prefix=PREFIX)
    manifest, candidates = _candidates(subject)
    local = c.publish_catalogue(subject.LocalBlobStore(work / "local"), manifest, candidates)
    result: dict[str, Any] = {}
    result["first publication report"] = (
        "as published locally"
        if c.publish_catalogue(store, manifest, candidates) == local
        else "differs"
    )
    result["first publication requests"] = client.take()
    report = c.publish_catalogue(store, manifest, candidates)
    result["second publication"] = [report["files_published"], report["catalogue_published"]]
    result["second publication requests"] = client.take()
    catalog = c.DataCatalog(work / "cache", store=store)
    result["listing"] = [entry.definition.dataset_id for entry in catalog.list()]
    result["listing requests"] = client.take()
    result["listing again"] = [entry.definition.dataset_id for entry in catalog.list()]
    result["listing again requests"] = client.take()
    entry = next(item for item in catalog.list() if item.parquet_sha256 == GEOGRAPHY_YEAR)
    client.take()
    resolved = catalog.load(entry.pin())
    result["load"] = _resolved(subject, resolved, catalog.cache_root)
    result["load requests"] = client.take()
    catalog.load(entry.pin())
    result["load again requests"] = client.take()
    result["cache"] = _files(catalog.cache_root)
    other = next(item for item in catalog.list() if item.parquet_sha256 != GEOGRAPHY_YEAR)
    client.take()
    client.short = 1
    result["truncated body"] = _outcome(lambda: catalog.load(other.pin()))
    result["truncated body requests"] = client.take()
    client.short = 0
    key = f"{PREFIX}/{c._artifact_key(other.parquet_sha256)}"
    client.objects[key] = client.objects[key] + b"x"
    result["object above its size"] = _outcome(lambda: catalog.load(other.pin()))
    result["object above its size requests"] = client.take()
    del client.objects[key]
    result["object missing"] = _outcome(lambda: catalog.load(other.pin()))
    result["object missing requests"] = client.take()
    result["cache after refusals"] = _files(catalog.cache_root)
    client.objects[f"{PREFIX}/catalog/v1/{'f' * 64}.json"] = b" " * (1024 * 1024 + 1)
    result["catalogue above the manifest budget"] = _outcome(catalog.list)
    del client.objects[f"{PREFIX}/catalog/v1/{'f' * 64}.json"]
    client.objects[f"{PREFIX}/catalog/v1/nested/{IDENTITY}.json"] = b"{}"
    result["nested catalogue object"] = _outcome(catalog.list)
    del client.objects[f"{PREFIX}/catalog/v1/nested/{IDENTITY}.json"]
    for index in range(1001):
        client.objects[f"{PREFIX}/catalog/v2/{index:064x}.json"] = b"{}"
    result["more catalogues than the budget"] = _outcome(catalog.list)
    client.take()
    return result


def discovery(subject: Any, work: Path) -> dict[str, Any]:
    """``DataCatalog`` over a local archive: listing, search, loading and the verified cache."""
    c = subject.catalogue
    archive = _published(subject, work / "archive")
    unused = c.DataCatalog(work / "unused")
    result: dict[str, Any] = {
        "nothing archived": _outcome(unused.list),
        "nothing archived creates no cache": (work / "unused").exists(),
    }
    catalog = c.DataCatalog(work / "cache", store=archive)
    listed = catalog.list()
    result["listing"] = [entry.definition.dataset_id for entry in listed]
    result["listing describes the parsed manifest"] = [entry.describe() for entry in listed] == [
        entry.describe() for entry in c.parse_manifest(_raw(subject), IDENTITY)
    ]
    result["cache after listing"] = _files(catalog.cache_root)
    searches = (
        "unweighted",
        "UNWEIGHTED Pay",
        "calendar_year nominal_gbp_per_week",
        "ons-pay.observations",
        "registry_commit",
        "diogoribeiro7/data",
        "archived_parquet",
        "nothing-matches",
        "",
    )
    result["searches"] = {
        query: [entry.definition.dataset_id for entry in catalog.search(query)]
        for query in searches
    }
    entry = catalog.search("unweighted")[0]
    pin = entry.pin(("geography", "pay_year", "median_area_weekly_pay_gbp"))
    result["load with columns"] = _resolved(subject, catalog.load(pin), catalog.cache_root)
    result["load whole table"] = _resolved(subject, catalog.load(entry.pin()), catalog.cache_root)
    result["cache after loading"] = _files(catalog.cache_root)
    offline = c.DataCatalog(work / "cache")
    result["offline listing"] = [item.definition.dataset_id for item in offline.list()]
    result["offline load"] = _resolved(subject, offline.load(pin), offline.cache_root)
    others = [item for item in offline.list() if item.parquet_sha256 != entry.parquet_sha256]
    result["offline table not cached"] = _outcome(lambda: offline.load(others[0].pin()))
    result["offline catalogue not cached"] = _outcome(
        lambda: offline.load(c.DatasetPin(pin.dataset_id, "e" * 64, pin.parquet_sha256))
    )
    result["pin of another table"] = _outcome(
        lambda: catalog.load(c.DatasetPin(pin.dataset_id, IDENTITY, others[0].parquet_sha256))
    )
    result["pin of an unknown dataset"] = _outcome(
        lambda: catalog.load(c.DatasetPin("example-family.table", IDENTITY, "f" * 64))
    )
    cached = catalog.cache_root / c._artifact_key(entry.parquet_sha256)
    cached.write_bytes(b"corrupt")
    result["corrupt cached table"] = _outcome(lambda: catalog.load(pin))
    result["corrupt cached table kept"] = cached.read_bytes() == b"corrupt"
    cached.write_bytes(b"x" * (entry.size_bytes + 1))
    result["oversized cached table"] = _outcome(lambda: catalog.load(pin))
    cached_manifest = catalog.cache_root / c._catalog_key(IDENTITY)
    cached_manifest.write_bytes(_raw(subject) + b" ")
    result["corrupt cached catalogue"] = _outcome(catalog.list)
    result["cache path escape"] = _outcome(lambda: catalog._cache_path("../outside"))
    result["cache path inside"] = _outcome(
        lambda: catalog._cache_path("a/../b").relative_to(catalog.cache_root).as_posix()
    )
    misplaced = subject.LocalBlobStore(work / "misplaced")
    misplaced.put_bytes(f"catalog/v2/{IDENTITY}.json", _raw(subject))
    wrong = c.DataCatalog(work / "wrong-cache", store=misplaced)
    result["v1 catalogue in the v2 namespace"] = _outcome(wrong.list)
    result["v1 catalogue in the v2 namespace is not cached"] = _files(work / "wrong-cache")
    stray = subject.LocalBlobStore(work / "stray")
    stray.put_bytes("catalog/v1/latest.json", b"{}")
    result["catalogue object not named by a hash"] = _outcome(
        c.DataCatalog(work / "stray-cache", store=stray).list
    )
    (work / "named-cache" / "catalog" / "v1").mkdir(parents=True)
    (work / "named-cache" / "catalog" / "v1" / "latest.json").write_bytes(b"{}")
    result["cached catalogue not named by a hash"] = _outcome(
        c.DataCatalog(work / "named-cache").list
    )
    return result


def cache_writes(subject: Any, work: Path) -> dict[str, Any]:
    """``_cache_write`` and its ``.research-`` temporary files, through a recording mkstemp."""
    c = subject.catalogue
    calls: list[dict[str, Any]] = []
    real = c.tempfile

    def mkstemp(**kwargs: Any) -> tuple[int, str]:
        fd, name = real.mkstemp(**kwargs)
        calls.append(
            {
                "arguments": sorted(kwargs),
                "prefix": kwargs.get("prefix"),
                "suffix": kwargs.get("suffix"),
                "dir": Path(kwargs["dir"]).relative_to(work).as_posix(),
                "name starts with the prefix": Path(name).name.startswith(".research-"),
                "name length": len(Path(name).name),
            }
        )
        return fd, name

    target = work / "cache" / "nested" / "file.bin"
    result: dict[str, Any] = {}
    with _swapped(c, tempfile=SimpleNamespace(mkstemp=mkstemp)):
        result["new file"] = _outcome(lambda: c._cache_write(target, b"payload", 10))
        result["same bytes again"] = _outcome(lambda: c._cache_write(target, b"payload", 10))
        result["other bytes"] = _outcome(lambda: c._cache_write(target, b"changed", 10))
        result["file kept"] = target.read_bytes().decode()
        result["files"] = _files(work / "cache")
        archive = _published(subject, work / "archive")
        catalog = c.DataCatalog(work / "loaded", store=archive)
        entry = catalog.search("unweighted")[0]
        catalog.load(entry.pin())
        result["files after a load"] = _files(work / "loaded")
    result["mkstemp calls"] = calls
    return result


def reads(subject: Any, work: Path) -> dict[str, Any]:
    """``read_file`` and ``_read`` budgets and refusals."""
    c = subject.catalogue
    path = work / "file.bin"
    path.write_bytes(b"12345")

    class Injected:
        def __init__(self, payload: bytes) -> None:
            self.payload = payload

        def get_bytes(self, key: str) -> bytes:
            return self.payload

    local = subject.LocalBlobStore(work / "store")
    local.put_bytes("inside/file.bin", b"abc")
    return {
        "within budget": _outcome(lambda: c.read_file(path, 5).decode()),
        "above budget": _outcome(lambda: c.read_file(path, 4)),
        "directory": _outcome(lambda: c.read_file(work, 5)),
        "missing": _outcome(lambda: c.read_file(work / "missing", 5)),
        "injected store within budget": _outcome(
            lambda: c._read(Injected(b"abc"), "key", 3).decode()
        ),
        "injected store above budget": _outcome(lambda: c._read(Injected(b"abcd"), "key", 3)),
        "local store": _outcome(lambda: c._read(local, "inside/file.bin", 3).decode()),
        "local store above budget": _outcome(lambda: c._read(local, "inside/file.bin", 2)),
        "local store escape": _outcome(lambda: c._read(local, "../file.bin", 5)),
    }


def parsers(subject: Any, work: Path) -> dict[str, Any]:
    """Registering manifest parsers for other schema versions, and dispatching to them."""
    c, r = subject.catalogue, subject.registry
    r.MANIFEST_PARSERS.load()
    seen: list[Any] = []

    def parser(value: dict[str, Any], identity: str) -> tuple[Any, ...]:
        seen.append([value, identity])
        return ()

    seven = c.canonical({"schema_version": 7})
    result: dict[str, Any] = {}
    with _swapped(c, _MANIFEST_PARSERS=dict(c._MANIFEST_PARSERS)):
        for version in (1, True, "7", 7.0):
            result[f"version {version!r}"] = _outcome(
                partial(c.register_manifest_parser, version, parser)
            )
        result["unregistered version"] = _outcome(lambda: c.parse_manifest(seven, c.sha256(seven)))
        result["register 7"] = _outcome(lambda: c.register_manifest_parser(7, parser))
        result["register 7 again"] = _outcome(lambda: c.register_manifest_parser(7, parser))
        result["another parser for 7"] = _outcome(
            lambda: c.register_manifest_parser(7, lambda value, identity: ())
        )
        result["dispatch"] = _outcome(lambda: c.parse_manifest(seven, c.sha256(seven)))
        loose = json.dumps({"schema_version": 7}).encode()
        result["not canonical"] = _outcome(lambda: c.parse_manifest(loose, c.sha256(loose)))
        result["checksum first"] = _outcome(lambda: c.parse_manifest(seven, "0" * 64))
        result["seen"] = seen
    result["restored"] = 7 not in c._MANIFEST_PARSERS
    return result


def scenarios() -> dict[str, Callable[[Any, Path], dict[str, Any]]]:
    return {
        function.__name__: function
        for function in (
            encoding,
            constants,
            keys,
            models,
            registration,
            manifest,
            gdp_manifest,
            manifest_validation,
            pins,
            publication,
            publication_refusals,
            s3_archive,
            discovery,
            cache_writes,
            reads,
            parsers,
        )
    }


# End of the scenario code.

FROZEN: dict[str, Any] = {
    "encoding": {
        "empty object": "{}\n",
        "sorted keys and separators": '{"a":[1,2.5,null,true,false],"b":1,"c":{"y":[],"z":""}}\n',
        "unicode": '{"escaped":"quote \\" backslash \\\\ tab \\t","name":"Zürich £ é ñ 日本"}\n',
        "list": "[3,2,1]\n",
        "string": '"plain"\n',
        "integer": "100000000000000000000\n",
        "floats": "[1.0,0.1,1e+20,1e-07,-0.0,123456789.125]\n",
        "not a number": "raised ValueError",
        "not serialisable": "raised TypeError",
        "sha256 of no bytes": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "sha256 of the canonical empty object": (
            "ca3d163bab055381827226140568f3bef7eaac187cebd76878e0b63e9e442356"
        ),
        "fixture manifest is canonical": True,
        "fixture manifest identity": (
            "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
        ),
        "fixture manifest size": 3645,
    },
    "constants": {
        "HASH": "[0-9a-f]{64}",
        "COMMIT": "[0-9a-f]{40}",
        "CATALOG_PREFIX": "catalog/v1",
        "GENERIC_CATALOG_PREFIX": "catalog/v2",
        "DATASET_ID": "[a-z0-9][a-z0-9-]*\\.[a-z][a-z0-9_]*",
        "COLUMN_NAME": "[A-Za-z_][A-Za-z0-9_]*",
        "ARTIFACT_PREFIX": "parquet/v1",
        "MAX_MANIFEST": 1048576,
        "MAX_ARTIFACT": 67108864,
        "MAX_CATALOGUES": 1000,
        "ResearchDataError bases": [
            "ResearchDataError",
            "ValueError",
            "Exception",
            "BaseException",
            "object",
        ],
    },
    "keys": {
        "'0000000000000000000000000000000000000000000000000000000000000000'": {
            "catalogue": (
                "catalog/v1/0000000000000000000000000000000000000000000000000000000000000000.json"
            ),
            "generic catalogue": (
                "catalog/v2/0000000000000000000000000000000000000000000000000000000000000000.json"
            ),
            "artifact": (
                "parquet/v1/0000000000000000000000000000000000000000000000000000000000000000."
                "parquet"
            ),
            "hash_value": "0000000000000000000000000000000000000000000000000000000000000000",
        },
        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'": {
            "catalogue": (
                "catalog/v1/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef.json"
            ),
            "generic catalogue": (
                "catalog/v2/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef.json"
            ),
            "artifact": (
                "parquet/v1/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef."
                "parquet"
            ),
            "hash_value": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        },
        "'bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7'": {
            "catalogue": (
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json"
            ),
            "generic catalogue": (
                "catalog/v2/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json"
            ),
            "artifact": (
                "parquet/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7."
                "parquet"
            ),
            "hash_value": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
        },
        "'latest'": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "'gggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggggg'": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "' aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "''": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "None": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
        "7": {
            "catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "generic catalogue": "raised ResearchDataError: Expected a complete SHA-256.",
            "artifact": "raised ResearchDataError: Expected a complete SHA-256.",
            "hash_value": "raised ResearchDataError: Expected a complete SHA-256.",
        },
    },
    "models": {
        "dataset ids": [
            "gdp-resilience.country_economy_year",
            "gdp-resilience.country_wealth_year",
            "gdp-resilience.eurostat_sector_year",
            "gdp-resilience.eurostat_concentration_year",
            "gdp-resilience.wdi_observations",
            "gdp-resilience.cwon_observations",
            "gdp-resilience.nama_10_a10",
            "gdp-resilience.nama_10_a10_e",
            "gdp-resilience.nama_10_a64",
            "gdp-resilience.nama_10_a64_e",
            "ons-pay.observations",
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
        ],
        "names": {
            "gdp-resilience.country_economy_year": "country_economy_year",
            "gdp-resilience.country_wealth_year": "country_wealth_year",
            "gdp-resilience.eurostat_sector_year": "eurostat_sector_year",
            "gdp-resilience.eurostat_concentration_year": "eurostat_concentration_year",
            "gdp-resilience.wdi_observations": "wdi_observations",
            "gdp-resilience.cwon_observations": "cwon_observations",
            "gdp-resilience.nama_10_a10": "nama_10_a10",
            "gdp-resilience.nama_10_a10_e": "nama_10_a10_e",
            "gdp-resilience.nama_10_a64": "nama_10_a64",
            "gdp-resilience.nama_10_a64_e": "nama_10_a64_e",
            "ons-pay.observations": "observations",
            "ons-pay.geography_year": "geography_year",
            "ons-pay.local_authority_yoy": "local_authority_yoy",
        },
        "definition fields": [
            "dataset_id",
            "layer",
            "description",
            "columns",
            "grain",
            "year_column",
            "geography_column",
            "sources",
            "postgres_relation",
        ],
        "columns": {
            "gdp-resilience.country_economy_year": [
                {"name": "country_iso3", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "nominal_gdp_usd", "type": "DOUBLE", "unit": "current_usd"},
                {
                    "name": "gdp_ppp_intl_dollars",
                    "type": "DOUBLE",
                    "unit": "current_international_dollar_ppp",
                },
                {"name": "real_gdp_2015_usd", "type": "DOUBLE", "unit": "constant_2015_usd"},
                {"name": "population", "type": "DOUBLE", "unit": "persons"},
                {"name": "agriculture_pct_gdp", "type": "DOUBLE", "unit": "percent_gdp"},
                {"name": "industry_pct_gdp", "type": "DOUBLE", "unit": "percent_gdp"},
                {"name": "manufacturing_pct_gdp", "type": "DOUBLE", "unit": "percent_gdp"},
                {"name": "services_pct_gdp", "type": "DOUBLE", "unit": "percent_gdp"},
                {"name": "indicators_observed", "type": "BIGINT", "unit": "count"},
                {"name": "indicators_explicit_null", "type": "BIGINT", "unit": "count"},
                {"name": "indicators_absent", "type": "BIGINT", "unit": "count"},
                {"name": "real_gdp_presence", "type": "VARCHAR", "unit": None},
                {"name": "population_presence", "type": "VARCHAR", "unit": None},
                {
                    "name": "nominal_gdp_per_capita_usd",
                    "type": "DOUBLE",
                    "unit": "current_usd_per_capita",
                },
                {
                    "name": "gdp_ppp_per_capita_intl_dollars",
                    "type": "DOUBLE",
                    "unit": "current_international_dollar_ppp_per_capita",
                },
                {
                    "name": "real_gdp_per_capita_2015_usd",
                    "type": "DOUBLE",
                    "unit": "constant_2015_usd_per_capita",
                },
                {
                    "name": "nonmanufacturing_industry_pct_gdp",
                    "type": "DOUBLE",
                    "unit": "percent_gdp",
                },
                {"name": "sector_sum_pct_gdp", "type": "DOUBLE", "unit": "percent_gdp"},
                {
                    "name": "unallocated_pct_gdp",
                    "type": "DOUBLE",
                    "unit": "percentage_points_of_gdp",
                },
                {"name": "hhi_three_broad_sectors", "type": "DOUBLE", "unit": "dimensionless"},
                {"name": "hhi_four_sectors", "type": "DOUBLE", "unit": "dimensionless"},
                {
                    "name": "effective_three_sectors",
                    "type": "DOUBLE",
                    "unit": "effective_sector_count",
                },
                {
                    "name": "effective_four_sectors",
                    "type": "DOUBLE",
                    "unit": "effective_sector_count",
                },
                {"name": "real_gdp_yoy_pct", "type": "DOUBLE", "unit": "percent_change"},
                {"name": "real_gdp_per_capita_yoy_pct", "type": "DOUBLE", "unit": "percent_change"},
                {"name": "vintage_sha256", "type": "VARCHAR", "unit": None},
            ],
            "gdp-resilience.country_wealth_year": [
                {"name": "country_iso3", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {
                    "name": "real_wealth_pc_chained_2019_usd",
                    "type": "DOUBLE",
                    "unit": "real_chained_2019_usd_per_capita",
                },
                {
                    "name": "produced_capital_pc",
                    "type": "DOUBLE",
                    "unit": "real_chained_2019_usd_per_capita",
                },
                {
                    "name": "human_capital_pc",
                    "type": "DOUBLE",
                    "unit": "real_chained_2019_usd_per_capita",
                },
                {
                    "name": "renewable_natural_capital_pc",
                    "type": "DOUBLE",
                    "unit": "real_chained_2019_usd_per_capita",
                },
                {
                    "name": "nonrenewable_natural_capital_pc",
                    "type": "DOUBLE",
                    "unit": "real_chained_2019_usd_per_capita",
                },
                {
                    "name": "foreign_assets_pc",
                    "type": "DOUBLE",
                    "unit": "real_chained_2019_usd_per_capita",
                },
                {
                    "name": "foreign_liabilities_pc",
                    "type": "DOUBLE",
                    "unit": "real_chained_2019_usd_per_capita",
                },
                {"name": "wealth_presence", "type": "VARCHAR", "unit": None},
                {"name": "indicators_observed", "type": "BIGINT", "unit": "count"},
                {"name": "indicators_explicit_null", "type": "BIGINT", "unit": "count"},
                {"name": "indicators_absent", "type": "BIGINT", "unit": "count"},
                {"name": "wealth_unit", "type": "VARCHAR", "unit": None},
                {
                    "name": "real_gdp_per_capita_2015_usd",
                    "type": "DOUBLE",
                    "unit": "constant_2015_usd_per_capita",
                },
                {"name": "real_gdp_per_capita_yoy_pct", "type": "DOUBLE", "unit": "percent_change"},
                {
                    "name": "real_wealth_per_capita_yoy_pct",
                    "type": "DOUBLE",
                    "unit": "percent_change",
                },
                {"name": "bulgaria_1996_baseline_flag", "type": "BOOLEAN", "unit": None},
                {"name": "vintage_sha256", "type": "VARCHAR", "unit": None},
            ],
            "gdp-resilience.eurostat_sector_year": [
                {"name": "level", "type": "VARCHAR", "unit": None},
                {"name": "geo", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "sector", "type": "VARCHAR", "unit": None},
                {
                    "name": "nominal_gva_million_eur",
                    "type": "DOUBLE",
                    "unit": "current_million_eur",
                },
                {
                    "name": "real_gva_clv2020_million_eur",
                    "type": "DOUBLE",
                    "unit": "chain_linked_2020_million_eur",
                },
                {"name": "nominal_presence", "type": "VARCHAR", "unit": None},
                {"name": "real_presence", "type": "VARCHAR", "unit": None},
                {"name": "nominal_flag", "type": "VARCHAR", "unit": None},
                {"name": "real_flag", "type": "VARCHAR", "unit": None},
                {
                    "name": "total_nominal_gva_million_eur",
                    "type": "DOUBLE",
                    "unit": "current_million_eur",
                },
                {"name": "partition_member", "type": "BOOLEAN", "unit": None},
                {"name": "hours_thousand", "type": "DOUBLE", "unit": "thousand_hours"},
                {"name": "hours_presence", "type": "VARCHAR", "unit": None},
                {"name": "hours_flag", "type": "VARCHAR", "unit": None},
                {"name": "gva_share_pct", "type": "DOUBLE", "unit": "percent_of_nominal_gva"},
                {
                    "name": "real_gva_per_hour_eur",
                    "type": "DOUBLE",
                    "unit": "chain_linked_2020_eur_per_hour",
                },
                {"name": "real_gva_yoy_pct", "type": "DOUBLE", "unit": "percent_change"},
                {"name": "productivity_yoy_pct", "type": "DOUBLE", "unit": "percent_change"},
                {"name": "vintage_sha256", "type": "VARCHAR", "unit": None},
            ],
            "gdp-resilience.eurostat_concentration_year": [
                {"name": "level", "type": "VARCHAR", "unit": None},
                {"name": "geo", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "expected_sectors", "type": "INTEGER", "unit": "count"},
                {"name": "partition_rows", "type": "BIGINT", "unit": "count"},
                {"name": "observed_sectors", "type": "BIGINT", "unit": "count"},
                {"name": "reported_total_gva", "type": "DOUBLE", "unit": "current_million_eur"},
                {"name": "observed_sector_sum", "type": "DOUBLE", "unit": "current_million_eur"},
                {
                    "name": "residual_pct_total",
                    "type": "DOUBLE",
                    "unit": "percentage_points_of_total_gva",
                },
                {"name": "complete_partition", "type": "BOOLEAN", "unit": None},
                {"name": "hhi", "type": "DOUBLE", "unit": "dimensionless"},
                {"name": "effective_sectors", "type": "DOUBLE", "unit": "effective_sector_count"},
                {"name": "vintage_sha256", "type": "VARCHAR", "unit": None},
            ],
            "gdp-resilience.wdi_observations": [
                {"name": "dataset_id", "type": "VARCHAR", "unit": None},
                {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                {"name": "source_id", "type": "VARCHAR", "unit": None},
                {"name": "indicator", "type": "VARCHAR", "unit": None},
                {"name": "indicator_name", "type": "VARCHAR", "unit": None},
                {"name": "country_iso3", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "unit_code", "type": "VARCHAR", "unit": None},
                {"name": "source_unit", "type": "VARCHAR", "unit": None},
                {"name": "status_flag", "type": "VARCHAR", "unit": None},
                {"name": "source_decimals", "type": "INTEGER", "unit": "decimal_places"},
                {"name": "presence", "type": "VARCHAR", "unit": None},
                {"name": "value", "type": "DOUBLE", "unit": "see_unit_code"},
                {"name": "source_path", "type": "VARCHAR", "unit": None},
                {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                {"name": "source_position", "type": "BIGINT", "unit": "zero_based_index"},
            ],
            "gdp-resilience.cwon_observations": [
                {"name": "dataset_id", "type": "VARCHAR", "unit": None},
                {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                {"name": "source_id", "type": "VARCHAR", "unit": None},
                {"name": "indicator", "type": "VARCHAR", "unit": None},
                {"name": "indicator_name", "type": "VARCHAR", "unit": None},
                {"name": "country_iso3", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "unit_code", "type": "VARCHAR", "unit": None},
                {"name": "source_unit", "type": "VARCHAR", "unit": None},
                {"name": "status_flag", "type": "VARCHAR", "unit": None},
                {"name": "source_decimals", "type": "INTEGER", "unit": "decimal_places"},
                {"name": "presence", "type": "VARCHAR", "unit": None},
                {"name": "value", "type": "DOUBLE", "unit": "see_unit_code"},
                {"name": "source_path", "type": "VARCHAR", "unit": None},
                {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                {"name": "source_position", "type": "BIGINT", "unit": "zero_based_index"},
            ],
            "gdp-resilience.nama_10_a10": [
                {"name": "dataset_id", "type": "VARCHAR", "unit": None},
                {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                {"name": "source_table", "type": "VARCHAR", "unit": None},
                {"name": "frequency", "type": "VARCHAR", "unit": None},
                {"name": "unit_code", "type": "VARCHAR", "unit": None},
                {"name": "na_item", "type": "VARCHAR", "unit": None},
                {"name": "nace_r2", "type": "VARCHAR", "unit": None},
                {"name": "geo", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "presence", "type": "VARCHAR", "unit": None},
                {"name": "value", "type": "DOUBLE", "unit": "see_unit_code"},
                {"name": "status_flag", "type": "VARCHAR", "unit": None},
                {"name": "source_path", "type": "VARCHAR", "unit": None},
                {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                {"name": "source_position", "type": "BIGINT", "unit": "zero_based_index"},
            ],
            "gdp-resilience.nama_10_a10_e": [
                {"name": "dataset_id", "type": "VARCHAR", "unit": None},
                {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                {"name": "source_table", "type": "VARCHAR", "unit": None},
                {"name": "frequency", "type": "VARCHAR", "unit": None},
                {"name": "unit_code", "type": "VARCHAR", "unit": None},
                {"name": "na_item", "type": "VARCHAR", "unit": None},
                {"name": "nace_r2", "type": "VARCHAR", "unit": None},
                {"name": "geo", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "presence", "type": "VARCHAR", "unit": None},
                {"name": "value", "type": "DOUBLE", "unit": "see_unit_code"},
                {"name": "status_flag", "type": "VARCHAR", "unit": None},
                {"name": "source_path", "type": "VARCHAR", "unit": None},
                {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                {"name": "source_position", "type": "BIGINT", "unit": "zero_based_index"},
            ],
            "gdp-resilience.nama_10_a64": [
                {"name": "dataset_id", "type": "VARCHAR", "unit": None},
                {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                {"name": "source_table", "type": "VARCHAR", "unit": None},
                {"name": "frequency", "type": "VARCHAR", "unit": None},
                {"name": "unit_code", "type": "VARCHAR", "unit": None},
                {"name": "na_item", "type": "VARCHAR", "unit": None},
                {"name": "nace_r2", "type": "VARCHAR", "unit": None},
                {"name": "geo", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "presence", "type": "VARCHAR", "unit": None},
                {"name": "value", "type": "DOUBLE", "unit": "see_unit_code"},
                {"name": "status_flag", "type": "VARCHAR", "unit": None},
                {"name": "source_path", "type": "VARCHAR", "unit": None},
                {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                {"name": "source_position", "type": "BIGINT", "unit": "zero_based_index"},
            ],
            "gdp-resilience.nama_10_a64_e": [
                {"name": "dataset_id", "type": "VARCHAR", "unit": None},
                {"name": "registry_commit", "type": "VARCHAR", "unit": None},
                {"name": "source_table", "type": "VARCHAR", "unit": None},
                {"name": "frequency", "type": "VARCHAR", "unit": None},
                {"name": "unit_code", "type": "VARCHAR", "unit": None},
                {"name": "na_item", "type": "VARCHAR", "unit": None},
                {"name": "nace_r2", "type": "VARCHAR", "unit": None},
                {"name": "geo", "type": "VARCHAR", "unit": None},
                {"name": "year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "presence", "type": "VARCHAR", "unit": None},
                {"name": "value", "type": "DOUBLE", "unit": "see_unit_code"},
                {"name": "status_flag", "type": "VARCHAR", "unit": None},
                {"name": "source_path", "type": "VARCHAR", "unit": None},
                {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                {"name": "source_position", "type": "BIGINT", "unit": "zero_based_index"},
            ],
            "ons-pay.observations": [
                {"name": "area_code", "type": "VARCHAR", "unit": None},
                {"name": "area_name", "type": "VARCHAR", "unit": None},
                {"name": "geography", "type": "VARCHAR", "unit": None},
                {"name": "reference_date", "type": "DATE", "unit": None},
                {"name": "pay_year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "weekly_pay_gbp", "type": "DOUBLE", "unit": "nominal_gbp_per_week"},
                {"name": "lci_95_gbp", "type": "DOUBLE", "unit": "nominal_gbp_per_week"},
                {"name": "uci_95_gbp", "type": "DOUBLE", "unit": "nominal_gbp_per_week"},
                {"name": "status_code", "type": "VARCHAR", "unit": None},
                {"name": "notes", "type": "VARCHAR", "unit": None},
                {"name": "source_sha256", "type": "VARCHAR", "unit": None},
                {"name": "registry_commit", "type": "VARCHAR", "unit": None},
            ],
            "ons-pay.geography_year": [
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
            "ons-pay.local_authority_yoy": [
                {"name": "area_code", "type": "VARCHAR", "unit": None},
                {"name": "area_name", "type": "VARCHAR", "unit": None},
                {"name": "reference_date", "type": "DATE", "unit": None},
                {"name": "pay_year", "type": "INTEGER", "unit": "calendar_year"},
                {"name": "weekly_pay_gbp", "type": "DOUBLE", "unit": "nominal_gbp_per_week"},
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
        },
        "describe_models": [
            {
                "dataset_id": "gdp-resilience.country_economy_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "GDP, population, real GDP per capita, growth, sector shares and concentration"
                ),
                "grain": ["country_iso3", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["world-bank-wdi-gdp-resilience-2026-11-26"],
                "year_column": "year",
                "geography_column": "country_iso3",
                "postgres_relation": "dpl_gdp_v1.country_economy_year",
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.country_wealth_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "Real chained wealth per capita, capital components and GDP growth comparison"
                ),
                "grain": ["country_iso3", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": [
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "world-bank-wdi-gdp-resilience-2026-11-26",
                ],
                "year_column": "year",
                "geography_column": "country_iso3",
                "postgres_relation": "dpl_gdp_v1.country_wealth_year",
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.cwon_observations",
                "model_version": 1,
                "layer": "silver",
                "description": "World Bank comprehensive wealth indicators",
                "grain": ["indicator", "country_iso3", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["world-bank-cwon-2024-gdp-resilience-2026-11-26"],
                "year_column": "year",
                "geography_column": "country_iso3",
                "postgres_relation": None,
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.eurostat_concentration_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "European industry concentration HHI, effective sectors and reconciliation "
                    "residuals"
                ),
                "grain": ["level", "geo", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": [
                    "eurostat-services-energy-time",
                    "eurostat-services-relative-prices",
                ],
                "year_column": "year",
                "geography_column": "geo",
                "postgres_relation": "dpl_gdp_v1.eurostat_concentration_year",
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.eurostat_sector_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "European industry gross value added, hours worked, sector shares and "
                    "productivity"
                ),
                "grain": ["level", "geo", "sector", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": [
                    "eurostat-services-energy-time",
                    "eurostat-services-relative-prices",
                ],
                "year_column": "year",
                "geography_column": "geo",
                "postgres_relation": "dpl_gdp_v1.eurostat_sector_year",
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a10",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A10 gross value added observations",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["eurostat-services-energy-time"],
                "year_column": "year",
                "geography_column": "geo",
                "postgres_relation": None,
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a10_e",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A10 employment and hours",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["eurostat-services-energy-time"],
                "year_column": "year",
                "geography_column": "geo",
                "postgres_relation": None,
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a64",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A64 industry national accounts",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["eurostat-services-relative-prices"],
                "year_column": "year",
                "geography_column": "geo",
                "postgres_relation": None,
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a64_e",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A64 employment and hours",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["eurostat-services-relative-prices"],
                "year_column": "year",
                "geography_column": "geo",
                "postgres_relation": None,
                "state": "model_defined",
            },
            {
                "dataset_id": "gdp-resilience.wdi_observations",
                "model_version": 1,
                "layer": "silver",
                "description": "World Bank WDI GDP and population indicators",
                "grain": ["indicator", "country_iso3", "year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["world-bank-wdi-gdp-resilience-2026-11-26"],
                "year_column": "year",
                "geography_column": "country_iso3",
                "postgres_relation": None,
                "state": "model_defined",
            },
            {
                "dataset_id": "ons-pay.geography_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "Unweighted distributions of area-level weekly pay by geography type; not "
                    "national pay"
                ),
                "grain": ["geography", "pay_year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["ons-gross-median-weekly-pay"],
                "year_column": "pay_year",
                "geography_column": "geography",
                "postgres_relation": "public.ons_pay_geography_year",
                "state": "model_defined",
            },
            {
                "dataset_id": "ons-pay.local_authority_yoy",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "Local authority nominal weekly pay and adjacent-year percentage changes"
                ),
                "grain": ["area_code", "pay_year"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["ons-gross-median-weekly-pay"],
                "year_column": "pay_year",
                "geography_column": "area_code",
                "postgres_relation": "public.ons_pay_local_authority_yoy",
                "state": "model_defined",
            },
            {
                "dataset_id": "ons-pay.observations",
                "model_version": 1,
                "layer": "silver",
                "description": (
                    "ONS nominal gross median weekly pay, confidence intervals and suppression "
                    "flags"
                ),
                "grain": ["area_code", "reference_date"],
                "columns": "<registry.columns(definition)>",
                "source_dataset_ids": ["ons-gross-median-weekly-pay"],
                "year_column": "pay_year",
                "geography_column": "area_code",
                "postgres_relation": None,
                "state": "model_defined",
            },
        ],
        "describe_models sha256": (
            "a6a495bf2cb9d69264168c2070277585e048e0ddd5c88b49227b5ba71b0e3492"
        ),
        "units": {
            "nominal_gdp_usd": "current_usd",
            "gdp_ppp_intl_dollars": "current_international_dollar_ppp",
            "real_gdp_2015_usd": "constant_2015_usd",
            "population": "persons",
            "nominal_gdp_per_capita_usd": "current_usd_per_capita",
            "gdp_ppp_per_capita_intl_dollars": "current_international_dollar_ppp_per_capita",
            "real_gdp_per_capita_2015_usd": "constant_2015_usd_per_capita",
            "unallocated_pct_gdp": "percentage_points_of_gdp",
            "residual_pct_total": "percentage_points_of_total_gva",
            "gva_share_pct": "percent_of_nominal_gva",
            "nominal_gva_million_eur": "current_million_eur",
            "total_nominal_gva_million_eur": "current_million_eur",
            "reported_total_gva": "current_million_eur",
            "observed_sector_sum": "current_million_eur",
            "real_gva_clv2020_million_eur": "chain_linked_2020_million_eur",
            "hours_thousand": "thousand_hours",
            "real_gva_per_hour_eur": "chain_linked_2020_eur_per_hour",
            "source_decimals": "decimal_places",
            "source_position": "zero_based_index",
            "value": "see_unit_code",
            "lci_95_gbp": "nominal_gbp_per_week",
            "uci_95_gbp": "nominal_gbp_per_week",
            "expected_sectors": "count",
            "partition_rows": "count",
            "observed_sectors": "count",
            "year": "calendar_year",
            "pay_year": "calendar_year",
            "previous_year": "calendar_year",
            "YEAR": None,
            "agriculture_pct_gdp": "percent_gdp",
            "pct_gdp": None,
            "real_gdp_yoy_pct": "percent_change",
            "yoy_nominal_pct": "percent_change",
            "yoy_pct": None,
            "hhi": "dimensionless",
            "hhi_four_sectors": "dimensionless",
            "effective_": "effective_sector_count",
            "effective_four_sectors": "effective_sector_count",
            "produced_capital_pc": "real_chained_2019_usd_per_capita",
            "_pc": "real_chained_2019_usd_per_capita",
            "real_wealth_pc_chained_2019_usd": "real_chained_2019_usd_per_capita",
            "weekly_pay_gbp": "nominal_gbp_per_week",
            "median_area_weekly_pay_gbp": "nominal_gbp_per_week",
            "previous_weekly_pay_gbp": "nominal_gbp_per_week",
            "indicators_observed": "count",
            "areas_total": "count",
            "indicators": None,
            "areas": None,
            "values": None,
            "country_iso3": None,
            "registry_commit": None,
            "": None,
        },
        "columns of an unregistered definition": [
            {"name": "area_code", "type": "VARCHAR", "unit": None},
            {"name": "area_name", "type": "VARCHAR", "unit": None},
            {"name": "geography", "type": "VARCHAR", "unit": None},
            {"name": "reference_date", "type": "DATE", "unit": None},
            {"name": "pay_year", "type": "INTEGER", "unit": None},
            {"name": "weekly_pay_gbp", "type": "DOUBLE", "unit": None},
            {"name": "lci_95_gbp", "type": "DOUBLE", "unit": None},
            {"name": "uci_95_gbp", "type": "DOUBLE", "unit": None},
            {"name": "status_code", "type": "VARCHAR", "unit": None},
            {"name": "notes", "type": "VARCHAR", "unit": None},
            {"name": "source_sha256", "type": "VARCHAR", "unit": None},
            {"name": "registry_commit", "type": "VARCHAR", "unit": None},
        ],
        "columns of an unknown dataset": [
            {"name": "area_code", "type": "VARCHAR", "unit": None},
            {"name": "area_name", "type": "VARCHAR", "unit": None},
            {"name": "geography", "type": "VARCHAR", "unit": None},
            {"name": "reference_date", "type": "DATE", "unit": None},
            {"name": "pay_year", "type": "INTEGER", "unit": None},
            {"name": "weekly_pay_gbp", "type": "DOUBLE", "unit": None},
            {"name": "lci_95_gbp", "type": "DOUBLE", "unit": None},
            {"name": "uci_95_gbp", "type": "DOUBLE", "unit": None},
            {"name": "status_code", "type": "VARCHAR", "unit": None},
            {"name": "notes", "type": "VARCHAR", "unit": None},
            {"name": "source_sha256", "type": "VARCHAR", "unit": None},
            {"name": "registry_commit", "type": "VARCHAR", "unit": None},
        ],
    },
    "registration": {
        "same definitions again": None,
        "changed description": (
            "raised RegistryError: Conflicting model definition for gdp-resilience.country_economy_"
            "year."
        ),
        "another unit resolver": (
            "raised RegistryError: Conflicting model definition for gdp-resilience.country_economy_"
            "year."
        ),
        "conflict within one call": (
            "raised RegistryError: Conflicting model definition for example.table."
        ),
        "nothing registered by a conflict": False,
        "empty registry": "raised RegistryError: No analytical model definitions are registered.",
        "columns while empty": [{"name": "id", "type": "BIGINT", "unit": None}],
        "after a loader": ["example.table"],
        "columns once registered": [{"name": "id", "type": "BIGINT", "unit": "count"}],
        "read-only snapshot": "raised AttributeError",
        "name": "table",
        "restored": True,
    },
    "manifest": {
        "entries": [
            {
                "dataset_id": "ons-pay.geography_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "Unweighted distributions of area-level weekly pay by geography type; not "
                    "national pay"
                ),
                "columns": "<registry.columns(definition)>",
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
                                    "datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-"
                                    "pay.csv"
                                ),
                                "sha256": (
                                    "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                                    "fc"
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
                "columns": "<registry.columns(definition)>",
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
                                    "datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-"
                                    "pay.csv"
                                ),
                                "sha256": (
                                    "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                                    "fc"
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
                "columns": "<registry.columns(definition)>",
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
                                    "datasets/ons-gross-median-weekly-pay/raw/gross-median-weekly-"
                                    "pay.csv"
                                ),
                                "sha256": (
                                    "2cf9f4fb825bc24a57d9ad570552095c2e9dccd1b29bf00009e107a957df90"
                                    "fc"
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
        "generic details": [None, None, None],
        "pins": [
            {
                "dataset_id": "ons-pay.geography_year",
                "catalog_sha256": (
                    "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
                ),
                "parquet_sha256": (
                    "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970"
                ),
                "columns": [],
            },
            {
                "dataset_id": "ons-pay.local_authority_yoy",
                "catalog_sha256": (
                    "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
                ),
                "parquet_sha256": (
                    "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d"
                ),
                "columns": [],
            },
            {
                "dataset_id": "ons-pay.observations",
                "catalog_sha256": (
                    "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
                ),
                "parquet_sha256": (
                    "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec"
                ),
                "columns": [],
            },
        ],
        "pin with columns": ["geography", "pay_year"],
        "pin with an unknown column": "raised ResearchDataError: Invalid column selection.",
    },
    "gdp_manifest": {
        "identity": "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6",
        "entries": [
            {
                "dataset_id": "gdp-resilience.country_economy_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "GDP, population, real GDP per capita, growth, sector shares and concentration"
                ),
                "columns": "<registry.columns(definition)>",
                "grain": ["country_iso3", "year"],
                "year_column": "year",
                "geography_column": "country_iso3",
                "first_year": 2000,
                "last_year": 2010,
                "geographies": ["AAA", "BBB"],
                "rows": 10,
                "size_bytes": 100,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "734fd19a9cb190bf5cf8b0951dc8b8c15b5f086b8b313dd3c6046046430bd1bb"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": (
                    "965f2871f8d11a14acd1a8428318bb36f4bcaf77f8200ee732d21100bca4f0ca"
                ),
                "postgres_relation": "dpl_gdp_v1.country_economy_year",
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": ["world-bank-wdi-gdp-resilience-2026-11-26"],
            },
            {
                "dataset_id": "gdp-resilience.country_wealth_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "Real chained wealth per capita, capital components and GDP growth comparison"
                ),
                "columns": "<registry.columns(definition)>",
                "grain": ["country_iso3", "year"],
                "year_column": "year",
                "geography_column": "country_iso3",
                "first_year": 2000,
                "last_year": 2011,
                "geographies": ["AAA", "BBB"],
                "rows": 11,
                "size_bytes": 101,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "fbe7ae28095bbae7ad0b97fd5540bfd6da9675fb3076c7cf2dfbe3225d10afa1"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": (
                    "f8a6c792a0d2b2d5aef53fe88d7d0fa6327ea0311efa08a386313e1d3876cdc5"
                ),
                "postgres_relation": "dpl_gdp_v1.country_wealth_year",
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": [
                    "world-bank-cwon-2024-gdp-resilience-2026-11-26",
                    "world-bank-wdi-gdp-resilience-2026-11-26",
                ],
            },
            {
                "dataset_id": "gdp-resilience.cwon_observations",
                "model_version": 1,
                "layer": "silver",
                "description": "World Bank comprehensive wealth indicators",
                "columns": "<registry.columns(definition)>",
                "grain": ["indicator", "country_iso3", "year"],
                "year_column": "year",
                "geography_column": "country_iso3",
                "first_year": 2000,
                "last_year": 2012,
                "geographies": ["AAA", "BBB"],
                "rows": 12,
                "size_bytes": 102,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "65a1e39d478b10f1ba74aae606e5712d59cfd0f0b6388ebebb66466e3058b176"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": ["world-bank-cwon-2024-gdp-resilience-2026-11-26"],
            },
            {
                "dataset_id": "gdp-resilience.eurostat_concentration_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "European industry concentration HHI, effective sectors and reconciliation "
                    "residuals"
                ),
                "columns": "<registry.columns(definition)>",
                "grain": ["level", "geo", "year"],
                "year_column": "year",
                "geography_column": "geo",
                "first_year": 2000,
                "last_year": 2013,
                "geographies": ["AAA", "BBB"],
                "rows": 13,
                "size_bytes": 103,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "13e99bda50185c8c45359a5c14e0e84d9026b859abb627dad2cd182450386e63"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": (
                    "b502e36ec52eccba8caf575bddb21a26b66bbea021d74e21f38887717e63368d"
                ),
                "postgres_relation": "dpl_gdp_v1.eurostat_concentration_year",
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": [
                    "eurostat-services-energy-time",
                    "eurostat-services-relative-prices",
                ],
            },
            {
                "dataset_id": "gdp-resilience.eurostat_sector_year",
                "model_version": 1,
                "layer": "gold",
                "description": (
                    "European industry gross value added, hours worked, sector shares and "
                    "productivity"
                ),
                "columns": "<registry.columns(definition)>",
                "grain": ["level", "geo", "sector", "year"],
                "year_column": "year",
                "geography_column": "geo",
                "first_year": 2000,
                "last_year": 2014,
                "geographies": ["AAA", "BBB"],
                "rows": 14,
                "size_bytes": 104,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "289547b6f6a78fb08efe217a22b4545c9e305e2105c46e07eeb16b3f43a58c9d"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": (
                    "769937c6ea5903bd5a7304e8bcc1841b91418221dea25a4a23a9694095848ce7"
                ),
                "postgres_relation": "dpl_gdp_v1.eurostat_sector_year",
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": [
                    "eurostat-services-energy-time",
                    "eurostat-services-relative-prices",
                ],
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a10",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A10 gross value added observations",
                "columns": "<registry.columns(definition)>",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "year_column": "year",
                "geography_column": "geo",
                "first_year": 2000,
                "last_year": 2015,
                "geographies": ["AAA", "BBB"],
                "rows": 15,
                "size_bytes": 105,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "0e522cad17eb11843b4469ccde2654cfa4e263812bb54c9d621c2d5308250bc7"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": ["eurostat-services-energy-time"],
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a10_e",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A10 employment and hours",
                "columns": "<registry.columns(definition)>",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "year_column": "year",
                "geography_column": "geo",
                "first_year": 2000,
                "last_year": 2016,
                "geographies": ["AAA", "BBB"],
                "rows": 16,
                "size_bytes": 106,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "7729ff42ae2dd5861ed24197c960f29d9e9885a08351a9919c1fcfd288e398ab"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": ["eurostat-services-energy-time"],
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a64",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A64 industry national accounts",
                "columns": "<registry.columns(definition)>",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "year_column": "year",
                "geography_column": "geo",
                "first_year": 2000,
                "last_year": 2017,
                "geographies": ["AAA", "BBB"],
                "rows": 17,
                "size_bytes": 107,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "8e3e730f9091f5df416cf7e2b12556f3b6134cf9ad4e45790999f92f80bf280f"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": ["eurostat-services-relative-prices"],
            },
            {
                "dataset_id": "gdp-resilience.nama_10_a64_e",
                "model_version": 1,
                "layer": "silver",
                "description": "Eurostat A64 employment and hours",
                "columns": "<registry.columns(definition)>",
                "grain": ["frequency", "unit_code", "na_item", "nace_r2", "geo", "year"],
                "year_column": "year",
                "geography_column": "geo",
                "first_year": 2000,
                "last_year": 2018,
                "geographies": ["AAA", "BBB"],
                "rows": 18,
                "size_bytes": 108,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "91e18942098cee89aa8b2377e85940183c8252aed36f25ac4315f653472ba8e9"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": ["eurostat-services-relative-prices"],
            },
            {
                "dataset_id": "gdp-resilience.wdi_observations",
                "model_version": 1,
                "layer": "silver",
                "description": "World Bank WDI GDP and population indicators",
                "columns": "<registry.columns(definition)>",
                "grain": ["indicator", "country_iso3", "year"],
                "year_column": "year",
                "geography_column": "country_iso3",
                "first_year": 2000,
                "last_year": 2019,
                "geographies": ["AAA", "BBB"],
                "rows": 19,
                "size_bytes": 109,
                "catalog_sha256": (
                    "a70ee70104c90ee9f8eb4394d224527100a139b3108ca02fa23869f82257a6c6"
                ),
                "vintage_sha256": (
                    "3333333333333333333333333333333333333333333333333333333333333333"
                ),
                "parquet_sha256": (
                    "659634d5ad38ec2d8eec3fddf4399e545a4988398cfffeffa15048cf85a3ff57"
                ),
                "registry_repository": "DiogoRibeiro7/data",
                "model_sql_sha256": None,
                "postgres_relation": None,
                "state": "archived_parquet",
                "sources are the manifest's": True,
                "source dataset ids": ["world-bank-wdi-gdp-resilience-2026-11-26"],
            },
        ],
        "missing model SQL fingerprint": (
            "raised ResearchDataError: Incomplete model SQL fingerprints."
        ),
    },
    "manifest_validation": {
        "unchanged": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "extra top-level field": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "missing tables": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "schema version true": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "schema version 1.0": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "schema version text": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "schema version 9": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "schema version missing": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "family empty": "raised ResearchDataError: Missing or invalid catalogue metadata.",
        "family blank": "raised ResearchDataError: Missing or invalid catalogue metadata.",
        "family not text": "raised ResearchDataError: Missing or invalid catalogue metadata.",
        "family unknown": "raised ResearchDataError: Unsupported analytical model family.",
        "family prefix only": "raised ResearchDataError: Unsupported analytical model family.",
        "vintage not a hash": "raised ResearchDataError: Expected a complete SHA-256.",
        "sources not a list": "raised ResearchDataError: Invalid catalogue source inventory.",
        "sources empty": "raised ResearchDataError: Incomplete catalogue source inventory.",
        "source not an object": "raised ResearchDataError: Invalid catalogue source inventory.",
        "source with an extra field": (
            "raised ResearchDataError: Unexpected catalogue source fields."
        ),
        "source without citation": "raised ResearchDataError: Unexpected catalogue source fields.",
        "source of another dataset": (
            "raised ResearchDataError: Incomplete catalogue source inventory."
        ),
        "registry commit short": "raised ResearchDataError: Invalid registry commit.",
        "registry commit upper case": "raised ResearchDataError: Invalid registry commit.",
        "registry commit not text": (
            "raised ResearchDataError: Missing or invalid catalogue metadata."
        ),
        "source manifest not a hash": "raised ResearchDataError: Expected a complete SHA-256.",
        "citation blank": "raised ResearchDataError: Missing or invalid catalogue metadata.",
        "licence name too long": "raised ResearchDataError: Missing or invalid catalogue metadata.",
        "licence name at the limit": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "provider attribution without url": (
            "raised ResearchDataError: Incomplete original provider attribution."
        ),
        "provider attribution with an extra field": (
            "raised ResearchDataError: Incomplete original provider attribution."
        ),
        "provider snapshot blank": (
            "raised ResearchDataError: Missing or invalid catalogue metadata."
        ),
        "provider not an object": (
            "raised ResearchDataError: Incomplete original provider attribution."
        ),
        "objects empty": "raised ResearchDataError: Missing canonical object pins.",
        "objects not a list": "raised ResearchDataError: Missing canonical object pins.",
        "object with an extra field": (
            "raised ResearchDataError: Invalid canonical object identity."
        ),
        "object path of another dataset": (
            "raised ResearchDataError: Invalid or duplicated source path."
        ),
        "object path outside raw": "raised ResearchDataError: Invalid or duplicated source path.",
        "object path traversal": "raised ResearchDataError: Invalid or duplicated source path.",
        "object path current directory": (
            "raised ResearchDataError: Invalid or duplicated source path."
        ),
        "object path empty part": "raised ResearchDataError: Invalid or duplicated source path.",
        "object path backslash": "raised ResearchDataError: Invalid or duplicated source path.",
        "object path nested": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "object hash invalid": "raised ResearchDataError: Expected a complete SHA-256.",
        "objects duplicated": "raised ResearchDataError: Invalid or duplicated source path.",
        "model SQL fingerprints for ons-pay": (
            "raised ResearchDataError: Incomplete model SQL fingerprints."
        ),
        "model SQL fingerprints not an object": (
            "raised ResearchDataError: Incomplete model SQL fingerprints."
        ),
        "tables not a list": (
            "raised ResearchDataError: Incomplete or duplicated catalogue table inventory."
        ),
        "table missing": (
            "raised ResearchDataError: Incomplete or duplicated catalogue table inventory."
        ),
        "table duplicated": (
            "raised ResearchDataError: Incomplete or duplicated catalogue table inventory."
        ),
        "table not an object": (
            "raised ResearchDataError: Incomplete or duplicated catalogue table inventory."
        ),
        "table with an extra field": "raised ResearchDataError: Unexpected table metadata fields.",
        "table without grain": "raised ResearchDataError: Unexpected table metadata fields.",
        "column unit differs": (
            "raised ResearchDataError: Catalogue schema differs from installed v1 model."
        ),
        "column type differs": (
            "raised ResearchDataError: Catalogue schema differs from installed v1 model."
        ),
        "columns reordered": (
            "raised ResearchDataError: Catalogue schema differs from installed v1 model."
        ),
        "grain reordered": (
            "raised ResearchDataError: Catalogue schema differs from installed v1 model."
        ),
        "rows negative": "raised ResearchDataError: Unexpected count or size.",
        "rows boolean": "raised ResearchDataError: Unexpected count or size.",
        "rows above the limit": "raised ResearchDataError: Unexpected count or size.",
        "rows at the limit": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "size zero": "raised ResearchDataError: Unexpected count or size.",
        "size above the artifact budget": "raised ResearchDataError: Unexpected count or size.",
        "size as a float": "raised ResearchDataError: Unexpected count or size.",
        "empty table without coverage": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "empty table with years": (
            "raised ResearchDataError: Empty table must not have a year range."
        ),
        "empty table with geographies": (
            "raised ResearchDataError: Invalid geographical grid coverage."
        ),
        "first year too early": "raised ResearchDataError: Unexpected count or size.",
        "first year missing": "raised ResearchDataError: Unexpected count or size.",
        "last year before first": "raised ResearchDataError: Unexpected count or size.",
        "last year too late": "raised ResearchDataError: Unexpected count or size.",
        "geographies unsorted": "raised ResearchDataError: Invalid geographical grid coverage.",
        "geographies duplicated": "raised ResearchDataError: Invalid geographical grid coverage.",
        "geography empty": "raised ResearchDataError: Invalid geographical grid coverage.",
        "geography too long": "raised ResearchDataError: Invalid geographical grid coverage.",
        "geography not text": "raised ResearchDataError: Invalid geographical grid coverage.",
        "geographies not a list": "raised ResearchDataError: Invalid geographical grid coverage.",
        "geographies missing": "raised ResearchDataError: Invalid geographical grid coverage.",
        "parquet hash invalid": "raised ResearchDataError: Expected a complete SHA-256.",
        "checksum differs": "raised ResearchDataError: Catalogue checksum or byte budget differs.",
        "identity not a hash": "raised ResearchDataError: Expected a complete SHA-256.",
        "above the byte budget": (
            "raised ResearchDataError: Catalogue checksum or byte budget differs."
        ),
        "not canonical": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "not an object": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "not JSON": "raised JSONDecodeError",
    },
    "pins": {
        "whole table": None,
        "columns": None,
        "unknown column": "raised ResearchDataError: Invalid column selection.",
        "duplicated column": "raised ResearchDataError: Invalid column selection.",
        "invalid column name": "raised ResearchDataError: Invalid column selection.",
        "unknown ons-pay table": "raised ResearchDataError: Unknown static analytical dataset.",
        "unknown gdp-resilience table": (
            "raised ResearchDataError: Unknown static analytical dataset."
        ),
        "other family": None,
        "upper-case family": "raised ResearchDataError: Invalid analytical dataset ID.",
        "no table": "raised ResearchDataError: Invalid analytical dataset ID.",
        "table with a hyphen": "raised ResearchDataError: Invalid analytical dataset ID.",
        "catalogue not a hash": "raised ResearchDataError: Expected a complete SHA-256.",
        "parquet not a hash": "raised ResearchDataError: Expected a complete SHA-256.",
    },
    "publication": {
        "first report": {
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "vintage_sha256": "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f",
            "tables": "<describe() of each entry of the fixture manifest>",
            "files_published": 3,
            "files_reused": 0,
            "catalogue_published": True,
        },
        "second report": {
            "catalog_sha256": "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7",
            "vintage_sha256": "a8dc906fa0f7f53999aa202de52a9dbad546da861c9ad7e6fc43af4ae79ab12f",
            "tables": "as in the first report",
            "files_published": 0,
            "files_reused": 3,
            "catalogue_published": False,
        },
        "objects": [
            [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                3645,
            ],
            [
                (
                    "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec."
                    "parquet"
                ),
                2658,
            ],
            [
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                2427,
            ],
            [
                (
                    "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d."
                    "parquet"
                ),
                2601,
            ],
        ],
        "each object is named by its SHA-256": [True, True, True, True],
    },
    "publication_refusals": {
        "candidate missing": {
            "outcome": "raised ResearchDataError: Candidate inventory differs from manifest.",
            "objects": [],
        },
        "candidates reordered": {
            "outcome": "raised ResearchDataError: Candidate inventory differs from manifest.",
            "objects": [],
        },
        "candidate metadata differs": {
            "outcome": "raised ResearchDataError: Candidate inventory differs from manifest.",
            "objects": [],
        },
        "candidate bytes appended": {
            "outcome": "raised ResearchDataError: Candidate bytes differ from verified metadata.",
            "objects": [],
        },
        "candidate bytes changed": {
            "outcome": "raised ResearchDataError: Candidate bytes differ from verified metadata.",
            "objects": [],
        },
        "candidate is a directory": {
            "outcome": "raised ResearchDataError: Expected a regular local artifact.",
            "objects": [],
        },
        "existing artifact differs": {
            "outcome": "raised ResearchDataError: Existing immutable archive object differs.",
            "objects": [
                [
                    (
                        "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed89405344997"
                        "0.parquet"
                    ),
                    5,
                ]
            ],
        },
        "existing catalogue differs": {
            "outcome": "raised ResearchDataError: Existing catalogue bytes differ.",
            "objects": [
                [
                    (
                        "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e"
                        "7.json"
                    ),
                    5,
                ]
            ],
        },
        "existing catalogue in place": {
            "outcome": [3, 0, False],
            "objects": [
                [
                    (
                        "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e"
                        "7.json"
                    ),
                    3645,
                ],
                [
                    (
                        "parquet/v1/5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123ae"
                        "c.parquet"
                    ),
                    2658,
                ],
                [
                    (
                        "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed89405344997"
                        "0.parquet"
                    ),
                    2427,
                ],
                [
                    (
                        "parquet/v1/d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6"
                        "d.parquet"
                    ),
                    2601,
                ],
            ],
        },
        "invalid manifest": {
            "outcome": "raised ResearchDataError: Invalid canonical catalogue manifest.",
            "objects": [],
        },
    },
    "s3_archive": {
        "first publication report": "as published locally",
        "first publication requests": [
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet)"
            ),
            (
                "head_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            (
                "put_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet, 2427)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            "read(2428)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            (
                "put_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet, 2601)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            "read(2602)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet)"
            ),
            (
                "put_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet, 2658)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet)"
            ),
            "read(2659)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            (
                "put_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json, 3645)"
            ),
            (
                "get_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            "read(3646)",
            "close()",
        ],
        "second publication": [0, False],
        "second publication requests": [
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            "read(2428)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            "read(2602)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet)"
            ),
            "read(2659)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            (
                "get_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            "read(3646)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            "read(2428)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            "read(2602)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet)"
            ),
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "5c331d13395a186ada370c403bf1dd4c38c6c081cc565510df36660972123aec.parquet)"
            ),
            "read(2659)",
            "close()",
            (
                "head_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            (
                "get_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            "read(3646)",
            "close()",
        ],
        "listing": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "listing requests": [
            "list_objects_v2(example-bucket, example-prefix/catalog/v1)",
            "list_objects_v2(example-bucket, example-prefix/catalog/v2)",
            (
                "get_object(example-bucket, example-prefix/catalog/v1/"
                "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json)"
            ),
            "read(3646)",
            "close()",
        ],
        "listing again": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "listing again requests": [
            "list_objects_v2(example-bucket, example-prefix/catalog/v1)",
            "list_objects_v2(example-bucket, example-prefix/catalog/v2)",
        ],
        "load": {
            "dataset_id": "ons-pay.geography_year",
            "starts with the entry's description": True,
            "added keys": ["path", "selected_columns"],
            "path": (
                "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                "parquet"
            ),
            "selected_columns": [
                "geography",
                "pay_year",
                "areas_total",
                "areas_with_pay",
                "areas_without_pay",
                "min_area_weekly_pay_gbp",
                "median_area_weekly_pay_gbp",
                "max_area_weekly_pay_gbp",
                "source_sha256",
                "registry_commit",
            ],
        },
        "load requests": [
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970.parquet)"
            ),
            "read(2428)",
            "close()",
        ],
        "load again requests": [],
        "cache": [
            [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                3645,
            ],
            [
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                2427,
            ],
        ],
        "truncated body": "raised StorageError: S3 stream failed.",
        "truncated body requests": [
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            "read(2602)",
            "close()",
        ],
        "object above its size": "raised StorageError: S3 stream failed.",
        "object above its size requests": [
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            ),
            "close()",
        ],
        "object missing": "raised FileNotFoundError: S3 object is missing.",
        "object missing requests": [
            (
                "get_object(example-bucket, example-prefix/parquet/v1/"
                "d28f7d8a249aa2c44ca94bc03d87dd17729794059857f7cd0626ac7223192d6d.parquet)"
            )
        ],
        "cache after refusals": [
            [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                3645,
            ],
            [
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                2427,
            ],
        ],
        "catalogue above the manifest budget": (
            "raised ResearchDataError: Unexpected catalogue object."
        ),
        "nested catalogue object": "raised ResearchDataError: Unexpected catalogue object.",
        "more catalogues than the budget": (
            "raised ResearchDataError: Catalogue discovery exceeds its manifest budget."
        ),
    },
    "discovery": {
        "nothing archived": [],
        "nothing archived creates no cache": False,
        "listing": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "listing describes the parsed manifest": True,
        "cache after listing": [
            [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                3645,
            ]
        ],
        "searches": {
            "unweighted": ["ons-pay.geography_year"],
            "UNWEIGHTED Pay": ["ons-pay.geography_year"],
            "calendar_year nominal_gbp_per_week": [
                "ons-pay.geography_year",
                "ons-pay.local_authority_yoy",
                "ons-pay.observations",
            ],
            "ons-pay.observations": ["ons-pay.observations"],
            "registry_commit": [
                "ons-pay.geography_year",
                "ons-pay.local_authority_yoy",
                "ons-pay.observations",
            ],
            "diogoribeiro7/data": [
                "ons-pay.geography_year",
                "ons-pay.local_authority_yoy",
                "ons-pay.observations",
            ],
            "archived_parquet": [
                "ons-pay.geography_year",
                "ons-pay.local_authority_yoy",
                "ons-pay.observations",
            ],
            "nothing-matches": [],
            "": ["ons-pay.geography_year", "ons-pay.local_authority_yoy", "ons-pay.observations"],
        },
        "load with columns": {
            "dataset_id": "ons-pay.geography_year",
            "starts with the entry's description": True,
            "added keys": ["path", "selected_columns"],
            "path": (
                "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                "parquet"
            ),
            "selected_columns": ["geography", "pay_year", "median_area_weekly_pay_gbp"],
        },
        "load whole table": {
            "dataset_id": "ons-pay.geography_year",
            "starts with the entry's description": True,
            "added keys": ["path", "selected_columns"],
            "path": (
                "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                "parquet"
            ),
            "selected_columns": [
                "geography",
                "pay_year",
                "areas_total",
                "areas_with_pay",
                "areas_without_pay",
                "min_area_weekly_pay_gbp",
                "median_area_weekly_pay_gbp",
                "max_area_weekly_pay_gbp",
                "source_sha256",
                "registry_commit",
            ],
        },
        "cache after loading": [
            [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                3645,
            ],
            [
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                2427,
            ],
        ],
        "offline listing": [
            "ons-pay.geography_year",
            "ons-pay.local_authority_yoy",
            "ons-pay.observations",
        ],
        "offline load": {
            "dataset_id": "ons-pay.geography_year",
            "starts with the entry's description": True,
            "added keys": ["path", "selected_columns"],
            "path": (
                "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                "parquet"
            ),
            "selected_columns": ["geography", "pay_year", "median_area_weekly_pay_gbp"],
        },
        "offline table not cached": (
            "raised ResearchDataError: Pinned table is not in the offline cache."
        ),
        "offline catalogue not cached": (
            "raised ResearchDataError: Pinned catalogue is not in the offline cache."
        ),
        "pin of another table": (
            "raised ResearchDataError: Article pin differs from the exact catalogue."
        ),
        "pin of an unknown dataset": "raised ResearchDataError: Expected a regular local artifact.",
        "corrupt cached table": (
            "raised ResearchDataError: Parquet checksum or size differs from the selected version."
        ),
        "corrupt cached table kept": True,
        "oversized cached table": (
            "raised ResearchDataError: File exceeds the configured byte budget."
        ),
        "corrupt cached catalogue": (
            "raised ResearchDataError: Catalogue checksum or byte budget differs."
        ),
        "cache path escape": "raised ResearchDataError: Cache path escapes its root.",
        "cache path inside": "a/../b",
        "v1 catalogue in the v2 namespace": (
            "raised ResearchDataError: Catalogue is in the wrong version namespace."
        ),
        "v1 catalogue in the v2 namespace is not cached": [],
        "catalogue object not named by a hash": (
            "raised ResearchDataError: Unexpected catalogue object."
        ),
        "cached catalogue not named by a hash": (
            "raised ResearchDataError: Expected a complete SHA-256."
        ),
    },
    "cache_writes": {
        "new file": None,
        "same bytes again": None,
        "other bytes": "raised ResearchDataError: Existing immutable cache file differs.",
        "file kept": "payload",
        "files": [["nested/file.bin", 7]],
        "files after a load": [
            [
                "catalog/v1/bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7.json",
                3645,
            ],
            [
                (
                    "parquet/v1/9dbf53b725f9221805ccb237ae9fa67129f3d9dfe0a42234f1ed894053449970."
                    "parquet"
                ),
                2427,
            ],
        ],
        "mkstemp calls": [
            {
                "arguments": ["dir", "prefix"],
                "prefix": ".research-",
                "suffix": None,
                "dir": "cache/nested",
                "name starts with the prefix": True,
                "name length": 18,
            },
            {
                "arguments": ["dir", "prefix"],
                "prefix": ".research-",
                "suffix": None,
                "dir": "cache/nested",
                "name starts with the prefix": True,
                "name length": 18,
            },
            {
                "arguments": ["dir", "prefix"],
                "prefix": ".research-",
                "suffix": None,
                "dir": "cache/nested",
                "name starts with the prefix": True,
                "name length": 18,
            },
            {
                "arguments": ["dir", "prefix"],
                "prefix": ".research-",
                "suffix": None,
                "dir": "loaded/catalog/v1",
                "name starts with the prefix": True,
                "name length": 18,
            },
            {
                "arguments": ["dir", "prefix"],
                "prefix": ".research-",
                "suffix": None,
                "dir": "loaded/parquet/v1",
                "name starts with the prefix": True,
                "name length": 18,
            },
        ],
    },
    "reads": {
        "within budget": "12345",
        "above budget": "raised ResearchDataError: File exceeds the configured byte budget.",
        "directory": "raised ResearchDataError: Expected a regular local artifact.",
        "missing": "raised ResearchDataError: Expected a regular local artifact.",
        "injected store within budget": "abc",
        "injected store above budget": (
            "raised ResearchDataError: Archive object exceeds the byte budget."
        ),
        "local store": "abc",
        "local store above budget": (
            "raised ResearchDataError: File exceeds the configured byte budget."
        ),
        "local store escape": "raised ResearchDataError: Archive path escapes its root.",
    },
    "parsers": {
        "version 1": (
            "raised ValueError: Register a manifest parser for an integer schema version other "
            "than 1."
        ),
        "version True": (
            "raised ValueError: Register a manifest parser for an integer schema version other "
            "than 1."
        ),
        "version '7'": (
            "raised ValueError: Register a manifest parser for an integer schema version other "
            "than 1."
        ),
        "version 7.0": (
            "raised ValueError: Register a manifest parser for an integer schema version other "
            "than 1."
        ),
        "unregistered version": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "register 7": None,
        "register 7 again": None,
        "another parser for 7": (
            "raised RegistryError: Conflicting parser for manifest schema version 7."
        ),
        "dispatch": [],
        "not canonical": "raised ResearchDataError: Invalid canonical catalogue manifest.",
        "checksum first": "raised ResearchDataError: Catalogue checksum or byte budget differs.",
        "seen": [
            [
                {"schema_version": 7},
                "80ea3d6963c1127b533502c2c0c269645fa0c2ac8c08f247ec699d169f74ed26",
            ]
        ],
        "restored": True,
    },
}

SUBJECT = SimpleNamespace(
    catalogue=catalogue,
    registry=registry,
    unit=models_v1.unit,
    LocalBlobStore=LocalBlobStore,
    S3BlobStore=S3BlobStore,
    fixture=FIXTURE,
)
SCENARIOS = scenarios()


@pytest.mark.parametrize("group", list(FROZEN))
def test_outcomes_are_frozen(group: str, tmp_path: Path) -> None:
    observed = _plain(SCENARIOS[group](SUBJECT, tmp_path))
    assert observed == FROZEN[group]
    # Dictionary equality ignores order; report keys and listings must also keep it.
    assert json.dumps(observed, ensure_ascii=False) == json.dumps(FROZEN[group], ensure_ascii=False)


def test_every_scenario_group_is_frozen() -> None:
    assert list(SCENARIOS) == list(FROZEN)


def test_the_fixture_is_the_frozen_catalogue() -> None:
    raw = (FIXTURE / "catalog" / "v1" / f"{IDENTITY}.json").read_bytes()
    assert catalogue.sha256(raw) == IDENTITY
    files = sorted(path.relative_to(FIXTURE).as_posix() for path in FIXTURE.rglob("*.*"))
    assert files == [
        ".gitattributes",
        f"catalog/v1/{IDENTITY}.json",
        *sorted(
            f"parquet/v1/{table['parquet_sha256']}.parquet" for table in json.loads(raw)["tables"]
        ),
    ]
    for table in json.loads(raw)["tables"]:
        payload = (FIXTURE / "parquet" / "v1" / f"{table['parquet_sha256']}.parquet").read_bytes()
        assert (len(payload), catalogue.sha256(payload)) == (
            table["size_bytes"],
            table["parquet_sha256"],
        )


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
