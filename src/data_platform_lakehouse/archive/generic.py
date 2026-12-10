"""Archive self-describing generic Silver tables with their reviewed provenance."""

from __future__ import annotations

import json
import re
from importlib import import_module
from pathlib import Path
from typing import Any, cast

from data_platform_lakehouse.archive.catalogue import (
    COLUMN_NAME,
    COMMIT,
    DATASET_ID,
    MAX_ARTIFACT,
    MAX_MANIFEST,
    Candidate,
    ResearchDataError,
    TableEntry,
    canonical,
    hash_value,
    read_file,
    register_manifest_parser,
    sha256,
)
from data_platform_lakehouse.archive.registry import Definition
from data_platform_lakehouse.curation.generic import (
    Connection,
    Plan,
    read_plan,
    validate_silver_rows,
)
from data_platform_lakehouse.raw.inventory import read_inventory

_REPOSITORY = "DiogoRibeiro7/data"
_RESERVED = {"gdp-resilience", "ons-pay"}
_SOURCE_ID = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_TYPES = {"VARCHAR", "BIGINT", "INTEGER", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP"}
_FORMATS = {
    "csv",
    "csv.gz",
    "parquet",
    "json",
    "jsonl",
    "jsonstat",
    "worldbank-json",
    "sdmx-csv",
    "xlsx-flat",
    "ameco-zip",
    "ec-oil-bulletin-prices",
    "ec-oil-bulletin-rates",
}
_RECEIPT_FIELDS = {
    "schema_version",
    "family",
    "registry",
    "inventory_sha256",
    "catalog_sha256",
    "recipe_sha256",
    "engine_version",
    "tables",
}
_TABLE_FIELDS = {
    "dataset_id",
    "layer",
    "model_version",
    "format",
    "columns",
    "grain",
    "rows",
    "sources",
    "parquet_sha256",
    "size_bytes",
    "artifact",
}


def _mapping(value: object) -> dict[str, Any]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ResearchDataError("Expected generic catalogue metadata.")
    return cast(dict[str, Any], value)


def _items(value: object) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not value:
        raise ResearchDataError("Expected a nonempty generic metadata inventory.")
    return [_mapping(item) for item in value]


def _text(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 16_384:
        raise ResearchDataError("Invalid generic catalogue text.")
    return value


def _integer(value: object, minimum: int, maximum: int) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not minimum <= value <= maximum:
        raise ResearchDataError("Invalid generic catalogue count or size.")
    return value


def _metadata_url(commit: str, dataset: str) -> str:
    return f"https://github.com/{_REPOSITORY}/blob/{commit}/datasets/{dataset}/metadata.yaml"


def _receipt_bytes(receipt: dict[str, Any]) -> bytes:
    """Match the original curation receipt encoding."""
    return (json.dumps(receipt, sort_keys=True, separators=(",", ":")) + "\n").encode()


def _attributions(raw: object, commit: str) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for item in _items(raw):
        dataset = _text(item.get("dataset_id"))
        if (
            _SOURCE_ID.fullmatch(dataset) is None
            or dataset in result
            or item.get("registry_commit") != commit
            or item.get("metadata_url") != _metadata_url(commit, dataset)
            or item.get("redistribution") != "allowed"
        ):
            raise ResearchDataError("Invalid generic source identity or licence.")
        for field in ("title", "description", "license_name", "license_url"):
            _text(item.get(field))
        provider = _mapping(item.get("source"))
        for field in ("publisher", "url", "snapshot"):
            _text(provider.get(field))
        result[dataset] = item
    return result


def _columns(raw: object) -> tuple[list[dict[str, object]], tuple[tuple[str, str], ...]]:
    metadata: list[dict[str, object]] = []
    schema: list[tuple[str, str]] = []
    names: set[str] = set()
    for item in _items(raw):
        name = _text(item.get("name"))
        kind = _text(item.get("type"))
        nullable = item.get("nullable")
        if (
            set(item) != {"name", "type", "nullable"}
            or COLUMN_NAME.fullmatch(name) is None
            or name.casefold() in names
            or kind not in _TYPES
            or not isinstance(nullable, bool)
        ):
            raise ResearchDataError("Invalid generic column contract.")
        names.add(name.casefold())
        schema.append((name, kind))
        metadata.append({"name": name, "type": kind, "nullable": nullable, "unit": None})
    return metadata, tuple(schema)


def _source_inputs(raw: object) -> list[dict[str, Any]]:
    inputs = _items(raw)
    paths: set[str] = set()
    for item in inputs:
        dataset = _text(item.get("dataset_id"))
        path = _text(item.get("path"))
        if (
            set(item) != {"dataset_id", "path", "sha256", "size_bytes"}
            or _SOURCE_ID.fullmatch(dataset) is None
            or not path.startswith(f"datasets/{dataset}/")
            or any(part in {"", ".", ".."} for part in path.split("/"))
            or "\\" in path
            or any(ord(char) < 32 or ord(char) == 127 for char in path)
            or path in paths
        ):
            raise ResearchDataError("Invalid or duplicate generic source path.")
        paths.add(path)
        hash_value(item["sha256"])
        _integer(item["size_bytes"], 0, 2**63 - 1)
    return inputs


def parse_generic_manifest(
    value: dict[str, Any], identity: str, *, max_artifact_bytes: int = MAX_ARTIFACT
) -> tuple[TableEntry, ...]:
    """Validate a v2 manifest before exposing dynamic models to existing readers."""
    if (
        set(value) != _RECEIPT_FIELDS | {"vintage_sha256", "sources"}
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 2
        or value["family"] != "generic-silver"
    ):
        raise ResearchDataError("Invalid generic catalogue envelope.")
    registry = _mapping(value["registry"])
    commit = _text(registry.get("commit"))
    expected_registry = {"repository": _REPOSITORY, "commit": commit}
    if registry != expected_registry or COMMIT.fullmatch(commit) is None:
        raise ResearchDataError("Invalid generic registry selection.")
    vintage = hash_value(value["vintage_sha256"])
    receipt = {key: value[key] for key in _RECEIPT_FIELDS}
    receipt["schema_version"] = 1
    if sha256(_receipt_bytes(receipt)) != vintage:
        raise ResearchDataError("Generic catalogue does not bind the curation manifest.")
    for field in ("inventory_sha256", "catalog_sha256", "recipe_sha256"):
        hash_value(value[field])
    engine = _text(value["engine_version"])
    sources = _attributions(value["sources"], commit)
    used_sources: set[str] = set()
    pins: dict[str, tuple[str, int]] = {}
    entries: list[TableEntry] = []
    ids: set[str] = set()
    for item in _items(value["tables"]):
        if set(item) != _TABLE_FIELDS:
            raise ResearchDataError("Unexpected generic table metadata.")
        dataset_id = _text(item["dataset_id"])
        if (
            DATASET_ID.fullmatch(dataset_id) is None
            or dataset_id.split(".")[0] in _RESERVED
            or dataset_id in ids
            or item["layer"] != "silver"
            or type(item["model_version"]) is not int
            or item["model_version"] != 1
            or _text(item["format"]) not in _FORMATS
        ):
            raise ResearchDataError("Invalid or duplicated generic analytical model.")
        ids.add(dataset_id)
        columns, schema = _columns(item["columns"])
        grain = item["grain"]
        nonnull = {column["name"] for column in columns if column["nullable"] is False}
        if (
            not isinstance(grain, list)
            or not grain
            or not all(isinstance(name, str) for name in grain)
            or len(set(grain)) != len(grain)
            or not set(grain) <= nonnull
        ):
            raise ResearchDataError("Invalid generic natural grain.")
        digest = hash_value(item["parquet_sha256"])
        if item["artifact"] != f"parquet/{digest}.parquet":
            raise ResearchDataError("Generic artifact path differs from its digest.")
        inputs = _source_inputs(item["sources"])
        source_ids = tuple(sorted({_text(source["dataset_id"]) for source in inputs}))
        if not set(source_ids) <= sources.keys():
            raise ResearchDataError("Missing generic source attribution.")
        used_sources.update(source_ids)
        for source in inputs:
            pin = (hash_value(source["sha256"]), _integer(source["size_bytes"], 0, 2**63 - 1))
            if pins.setdefault(_text(source["path"]), pin) != pin:
                raise ResearchDataError("Conflicting generic source pins.")
        attribution = tuple(
            {
                **sources[key],
                "objects": [source for source in inputs if source["dataset_id"] == key],
            }
            for key in source_ids
        )
        title = "; ".join(_text(source["title"]) for source in attribution)
        definition = Definition(
            dataset_id, "silver", title, schema, tuple(grain), None, None, source_ids
        )
        entries.append(
            TableEntry(
                definition,
                identity,
                vintage,
                digest,
                _integer(item["size_bytes"], 1, max_artifact_bytes),
                _integer(item["rows"], 1, 2**63 - 1),
                None,
                None,
                (),
                attribution,
                None,
                {
                    "columns": columns,
                    "registry_commit": commit,
                    "curation_manifest_sha256": vintage,
                    "inventory_sha256": value["inventory_sha256"],
                    "registry_catalog_sha256": value["catalog_sha256"],
                    "recipe_sha256": value["recipe_sha256"],
                    "engine_version": engine,
                    "source_inputs": inputs,
                },
            )
        )
    if used_sources != sources.keys():
        raise ResearchDataError("Generic catalogue contains unreferenced sources.")
    return tuple(sorted(entries, key=lambda entry: entry.definition.dataset_id))


def _catalog_attribution(
    catalog: Path, expected_sha: str, receipt: dict[str, Any], commit: str
) -> list[dict[str, Any]]:
    raw = read_file(catalog, 16 * 1024 * 1024)
    if sha256(raw) != expected_sha:
        raise ResearchDataError("Registry catalogue changed after validation.")
    document = _mapping(json.loads(raw))
    registry_sources = {item["id"]: item for item in _items(document["datasets"])}
    dataset_ids = {
        _text(source["dataset_id"])
        for table in _items(receipt["tables"])
        for source in _source_inputs(table["sources"])
    }
    result: list[dict[str, Any]] = []
    for dataset in sorted(dataset_ids):
        metadata = _mapping(registry_sources.get(dataset))
        license_info = _mapping(metadata.get("license"))
        provider = _mapping(metadata.get("source"))
        if license_info.get("redistribution") != "allowed":
            raise ResearchDataError("Generic source is not approved for redistribution.")
        result.append(
            {
                "dataset_id": dataset,
                "registry_commit": commit,
                "title": _text(metadata.get("title")),
                "description": _text(metadata.get("description")),
                "source": {
                    "publisher": _text(provider.get("publisher")),
                    "url": _text(provider.get("url")),
                    "snapshot": _text(metadata.get("snapshot")),
                },
                "license_name": _text(license_info.get("name")),
                "license_url": _text(license_info.get("url")),
                "redistribution": "allowed",
                "metadata_url": _metadata_url(commit, dataset),
            }
        )
    return result


def _local_path(root: Path, relative: str) -> Path:
    path = root / relative
    if not path.resolve().is_relative_to(root):
        raise ResearchDataError("Generic artifact escapes its curation root.")
    return path


def prepare_generic_manifest(
    *,
    root: Path,
    manifest_sha256: str,
    recipe: Path,
    inventory_manifest: Path,
    registry_catalog: Path,
    registry_commit: str,
    max_artifact_bytes: int = MAX_ARTIFACT,
) -> tuple[dict[str, Any], Plan]:
    """Bind a curation receipt to independent reviewed inputs, before reading artifacts."""
    root = root.resolve()
    identity = hash_value(manifest_sha256)
    raw = read_file(_local_path(root, f"manifests/{identity}.json"), MAX_MANIFEST)
    if sha256(raw) != identity:
        raise ResearchDataError("Generic curation manifest checksum differs.")
    receipt = _mapping(json.loads(raw))
    commit = registry_commit
    inventory = read_inventory(inventory_manifest, registry_catalog, expected_commit=commit)
    plan = read_plan(recipe, inventory)
    expected_header = {
        "schema_version": 1,
        "family": "generic-silver",
        "registry": {"repository": _REPOSITORY, "commit": registry_commit},
        "inventory_sha256": inventory.manifest_sha256,
        "catalog_sha256": inventory.catalog_sha256,
        "recipe_sha256": plan.recipe_sha256,
    }
    if (
        set(receipt) != _RECEIPT_FIELDS
        or _receipt_bytes(receipt) != raw
        or type(receipt["schema_version"]) is not int
        or any(receipt[key] != value for key, value in expected_header.items())
    ):
        raise ResearchDataError("Curation manifest differs from the trusted plan.")
    tables = _items(receipt["tables"])
    if len(tables) != len(plan.tables):
        raise ResearchDataError("Incomplete generic curation batch.")
    for table, item in zip(plan.tables, tables, strict=True):
        expected = {
            "dataset_id": table.dataset_id,
            "format": table.format,
            "columns": [
                {"name": column.name, "type": column.kind, "nullable": column.nullable}
                for column in table.columns
            ],
            "grain": list(table.grain),
            "sources": [
                {
                    "dataset_id": source.dataset_id,
                    "path": source.path,
                    "sha256": source.pin.sha256,
                    "size_bytes": source.pin.size_bytes,
                }
                for source in table.sources
            ],
        }
        if any(item.get(key) != value for key, value in expected.items()):
            raise ResearchDataError("Generic table differs from the reviewed recipe.")
    manifest = {
        **receipt,
        "schema_version": 2,
        "vintage_sha256": identity,
        "sources": _catalog_attribution(
            registry_catalog, inventory.catalog_sha256, receipt, registry_commit
        ),
    }
    if len(canonical(manifest)) > MAX_MANIFEST:
        raise ResearchDataError("Generic catalogue exceeds its byte budget.")
    parse_generic_manifest(
        manifest, sha256(canonical(manifest)), max_artifact_bytes=max_artifact_bytes
    )
    return manifest, plan


def from_generic(
    *,
    root: Path,
    manifest_sha256: str,
    recipe: Path,
    inventory_manifest: Path,
    registry_catalog: Path,
    registry_commit: str,
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    """Bind the receipt to independent inputs and recheck all local Parquet tables."""
    root = root.resolve()
    manifest, plan = prepare_generic_manifest(
        root=root,
        manifest_sha256=manifest_sha256,
        recipe=recipe,
        inventory_manifest=inventory_manifest,
        registry_catalog=registry_catalog,
        registry_commit=registry_commit,
    )
    tables = _items(manifest["tables"])
    candidates: list[Candidate] = []
    connection = cast(Connection, import_module("duckdb").connect(":memory:"))
    try:
        connection.execute("SET autoinstall_known_extensions = false")
        for table, item in zip(plan.tables, tables, strict=True):
            path = _local_path(root, _text(item["artifact"]))
            payload = read_file(path, MAX_ARTIFACT)
            if sha256(payload) != item["parquet_sha256"] or len(payload) != item["size_bytes"]:
                raise ResearchDataError("Generic Parquet bytes differ from the curation manifest.")
            connection.execute("DROP TABLE IF EXISTS silver_rows")
            connection.execute(
                "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_parquet(?)", [str(path)]
            )
            if validate_silver_rows(connection, table) != item["rows"]:
                raise ResearchDataError("Generic row count differs from the curation manifest.")
            if read_file(path, MAX_ARTIFACT) != payload:
                raise ResearchDataError("Generic Parquet changed during verification.")
            candidates.append(Candidate(item, path))
    finally:
        connection.close()
    return manifest, tuple(candidates)


def register() -> None:
    """Register the schema version 2 manifest parser with the catalogue (idempotent)."""
    register_manifest_parser(2, parse_generic_manifest)


register()
