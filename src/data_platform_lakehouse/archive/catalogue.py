"""Content-addressed analytical catalogues and verified local Parquet caching.

A catalogue is an immutable manifest published after every table is archived.
Its SHA-256 is an explicit research dependency, not a mutable latest pointer.
The private catalogue publisher and local filesystem are trusted; hashes prove
integrity, not authenticity. Use one controlled writer per archive.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_core.storage.store import BlobStore

from data_platform_lakehouse.archive import registry
from data_platform_lakehouse.archive.registry import Definition, RegistryError, columns

HASH = re.compile(r"[0-9a-f]{64}")
COMMIT = re.compile(r"[0-9a-f]{40}")
CATALOG_PREFIX = "catalog/v1"
GENERIC_CATALOG_PREFIX = "catalog/v2"
DATASET_ID = re.compile(r"[a-z0-9][a-z0-9-]*\.[a-z][a-z0-9_]*")
COLUMN_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
ARTIFACT_PREFIX = "parquet/v1"
MAX_MANIFEST = 1024 * 1024
MAX_ARTIFACT = 64 * 1024 * 1024
MAX_CATALOGUES = 1000


class ResearchDataError(ValueError):
    """Invalid or unavailable research catalogue, artifact or selection."""


def canonical(value: object) -> bytes:
    """Canonical JSON bytes; all catalogue fingerprints use this encoding."""
    return (
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        )
        + "\n"
    ).encode("utf-8")


def sha256(payload: bytes) -> str:
    """Return the SHA-256 of exact bytes."""
    return hashlib.sha256(payload).hexdigest()


def hash_value(value: object) -> str:
    """Require a full immutable SHA-256, never a branch or latest."""
    if not isinstance(value, str) or HASH.fullmatch(value) is None:
        raise ResearchDataError("Expected a complete SHA-256.")
    return value


def _integer(value: object, *, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ResearchDataError("Unexpected count or size.")
    return value


def _text(value: object) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > 16_384:
        raise ResearchDataError("Missing or invalid catalogue metadata.")
    return value


def read_file(path: Path, maximum: int) -> bytes:
    """Read a regular trusted local file with a strict size bound."""
    if path.is_symlink() or not path.is_file():
        raise ResearchDataError("Expected a regular local artifact.")
    with path.open("rb") as stream:
        raw = stream.read(maximum + 1)
    if len(raw) > maximum:
        raise ResearchDataError("File exceeds the configured byte budget.")
    return raw


def _read(store: BlobStore, key: str, maximum: int) -> bytes:
    """Use bounded GETs for S3/R2; never use an unrestricted remote body read."""
    if isinstance(store, S3BlobStore):
        with store.open_reader(key) as (size, stream):
            if size > maximum:
                raise ResearchDataError("Archive object exceeds the byte budget.")
            payload = stream.read(size + 1)
            if len(payload) != size:
                raise ResearchDataError("Archive object length differs.")
            return payload
    if isinstance(store, LocalBlobStore):
        path = store.root / key
        if not path.resolve().is_relative_to(store.root):
            raise ResearchDataError("Archive path escapes its root.")
        return read_file(path, maximum)
    # Injected BlobStore implementations are trusted bounded test adapters.
    payload = store.get_bytes(key)
    if len(payload) > maximum:
        raise ResearchDataError("Archive object exceeds the byte budget.")
    return payload


def _catalog_key(identity: str, *, generic: bool = False) -> str:
    prefix = GENERIC_CATALOG_PREFIX if generic else CATALOG_PREFIX
    return f"{prefix}/{hash_value(identity)}.json"


def _artifact_key(identity: str) -> str:
    return f"{ARTIFACT_PREFIX}/{hash_value(identity)}.parquet"


@dataclass(frozen=True, slots=True)
class DatasetPin:
    """Exact catalogue and artifact selection used by an individual article."""

    dataset_id: str
    catalog_sha256: str
    parquet_sha256: str
    columns: tuple[str, ...] = ()

    def validate(self) -> None:
        """Validate pins; check dynamic column selections against the archived schema."""
        if DATASET_ID.fullmatch(self.dataset_id) is None:
            raise ResearchDataError("Invalid analytical dataset ID.")
        hash_value(self.catalog_sha256)
        hash_value(self.parquet_sha256)
        if len(set(self.columns)) != len(self.columns) or any(
            COLUMN_NAME.fullmatch(name) is None for name in self.columns
        ):
            raise ResearchDataError("Invalid column selection.")
        definition = registry.definitions().get(self.dataset_id)
        if definition is not None:
            available = {name for name, _ in definition.columns}
            if not set(self.columns) <= available:
                raise ResearchDataError("Invalid column selection.")
        elif self.dataset_id.split(".")[0] in {"gdp-resilience", "ons-pay"}:
            raise ResearchDataError("Unknown static analytical dataset.")


@dataclass(frozen=True, slots=True)
class TableEntry:
    """One exact verified Parquet table in a catalogue snapshot."""

    definition: Definition
    catalog_sha256: str
    vintage_sha256: str
    parquet_sha256: str
    size_bytes: int
    rows: int
    first_year: int | None
    last_year: int | None
    geographies: tuple[str, ...]
    sources: tuple[dict[str, Any], ...]
    model_sql_sha256: str | None
    generic_details: dict[str, object] | None = None

    def pin(self, selected_columns: tuple[str, ...] = ()) -> DatasetPin:
        """Build a reproducible dependency without selecting an implicit latest."""
        result = DatasetPin(
            self.definition.dataset_id,
            self.catalog_sha256,
            self.parquet_sha256,
            selected_columns,
        )
        result.validate()
        if not set(selected_columns) <= {name for name, _ in self.definition.columns}:
            raise ResearchDataError("Invalid column selection.")
        return result

    def describe(self) -> dict[str, object]:
        """Portable metadata for discovery, with exact lineage and physical identity."""
        return {
            "dataset_id": self.definition.dataset_id,
            "model_version": 1,
            "layer": self.definition.layer,
            "description": self.definition.description,
            "columns": columns(self.definition),
            "grain": list(self.definition.grain),
            "year_column": self.definition.year_column,
            "geography_column": self.definition.geography_column,
            "first_year": self.first_year,
            "last_year": self.last_year,
            "geographies": list(self.geographies),
            "rows": self.rows,
            "size_bytes": self.size_bytes,
            "catalog_sha256": self.catalog_sha256,
            "vintage_sha256": self.vintage_sha256,
            "parquet_sha256": self.parquet_sha256,
            "sources": list(self.sources),
            "registry_repository": "DiogoRibeiro7/data",
            "model_sql_sha256": self.model_sql_sha256,
            "postgres_relation": self.definition.postgres_relation,
            "state": "archived_parquet",
            **(self.generic_details or {}),
        }


@dataclass(frozen=True, slots=True)
class ResolvedDataset:
    """A verified local file and its exact article dependency."""

    entry: TableEntry
    path: Path
    selected_columns: tuple[str, ...]

    def describe(self) -> dict[str, object]:
        return {
            **self.entry.describe(),
            "path": str(self.path),
            "selected_columns": list(self.selected_columns),
        }


def _sources(raw: object, family: str) -> tuple[dict[str, Any], ...]:
    """Validate structured source pins and provenance before exposing a catalogue."""
    expected_ids = {
        source
        for item in registry.definitions().values()
        if item.dataset_id.startswith(family + ".")
        for source in item.sources
    }
    if not isinstance(raw, list) or not all(isinstance(item, dict) for item in raw):
        raise ResearchDataError("Invalid catalogue source inventory.")
    if len(raw) != len(expected_ids) or {item.get("dataset_id") for item in raw} != expected_ids:
        raise ResearchDataError("Incomplete catalogue source inventory.")
    for item in raw:
        if set(item) != {
            "dataset_id",
            "registry_commit",
            "manifest_sha256",
            "source",
            "citation",
            "license_name",
            "license_url",
            "objects",
        }:
            raise ResearchDataError("Unexpected catalogue source fields.")
        dataset = _text(item["dataset_id"])
        if COMMIT.fullmatch(_text(item["registry_commit"])) is None:
            raise ResearchDataError("Invalid registry commit.")
        hash_value(item["manifest_sha256"])
        for field in ("citation", "license_name", "license_url"):
            _text(item[field])
        source = item["source"]
        if not isinstance(source, dict) or set(source) != {
            "publisher",
            "url",
            "snapshot",
            "retrieved_at",
        }:
            raise ResearchDataError("Incomplete original provider attribution.")
        for value in source.values():
            _text(value)
        objects = item["objects"]
        if not isinstance(objects, list) or not 1 <= len(objects) <= 256:
            raise ResearchDataError("Missing canonical object pins.")
        paths: set[str] = set()
        for obj in objects:
            if not isinstance(obj, dict) or set(obj) != {"path", "sha256"}:
                raise ResearchDataError("Invalid canonical object identity.")
            path = _text(obj["path"])
            if (
                not path.startswith(f"datasets/{dataset}/raw/")
                or any(part in ("", ".", "..") for part in path.split("/"))
                or "\\" in path
                or path in paths
            ):
                raise ResearchDataError("Invalid or duplicated source path.")
            paths.add(path)
            hash_value(obj["sha256"])
    return tuple(raw)


ManifestParser = Callable[[dict[str, Any], str], tuple[TableEntry, ...]]
"""Validate one decoded canonical manifest of a registered schema version."""

_MANIFEST_PARSERS: dict[int, ManifestParser] = {}


def register_manifest_parser(schema_version: int, parser: ManifestParser) -> None:
    """Parse canonical manifests of another schema version with ``parser``.

    Version 1 is built in. Registering the same parser again is a no-op; a different parser
    for a registered version raises :class:`RegistryError`.
    """
    if type(schema_version) is not int or schema_version == 1:
        raise ValueError("Register a manifest parser for an integer schema version other than 1.")
    if _MANIFEST_PARSERS.setdefault(schema_version, parser) != parser:
        raise RegistryError(f"Conflicting parser for manifest schema version {schema_version}.")


def _manifest_parser(schema_version: object) -> ManifestParser | None:
    """Return the registered parser whose schema version equals ``schema_version``."""
    registry.MANIFEST_PARSERS.load()
    for version, parser in tuple(_MANIFEST_PARSERS.items()):
        if schema_version == version:
            return parser
    return None


def parse_manifest(raw: bytes, identity: str) -> tuple[TableEntry, ...]:
    """Validate a complete manifest against its hash and installed model definitions."""
    if len(raw) > MAX_MANIFEST or sha256(raw) != hash_value(identity):
        raise ResearchDataError("Catalogue checksum or byte budget differs.")
    value = json.loads(raw)
    # Version 1 never consults (or loads) the registered parsers.
    if isinstance(value, dict) and value.get("schema_version") != 1:
        parser = _manifest_parser(value.get("schema_version"))
        if parser is not None:
            if canonical(value) != raw:
                raise ResearchDataError("Invalid canonical catalogue manifest.")
            return parser(value, identity)
    if (
        not isinstance(value, dict)
        or set(value)
        != {"schema_version", "family", "vintage_sha256", "sources", "sql_sha256", "tables"}
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 1
        or canonical(value) != raw
    ):
        raise ResearchDataError("Invalid canonical catalogue manifest.")
    family = _text(value["family"])
    definitions = {
        key: spec for key, spec in registry.definitions().items() if key.startswith(family + ".")
    }
    if not definitions:
        raise ResearchDataError("Unsupported analytical model family.")
    vintage = hash_value(value["vintage_sha256"])
    sources = _sources(value["sources"], family)
    sql = value["sql_sha256"]
    expected_sql = (
        {spec.name for spec in definitions.values() if spec.layer == "gold"}
        if family == "gdp-resilience"
        else set()
    )
    if not isinstance(sql, dict) or set(sql) != expected_sql:
        raise ResearchDataError("Incomplete model SQL fingerprints.")
    for digest in sql.values():
        hash_value(digest)
    tables = value["tables"]
    if (
        not isinstance(tables, list)
        or not all(isinstance(item, dict) for item in tables)
        or len(tables) != len(definitions)
        or {item.get("dataset_id") for item in tables} != set(definitions)
    ):
        raise ResearchDataError("Incomplete or duplicated catalogue table inventory.")
    entries = []
    for item in tables:
        if set(item) != {
            "dataset_id",
            "parquet_sha256",
            "size_bytes",
            "rows",
            "first_year",
            "last_year",
            "geographies",
            "columns",
            "grain",
        }:
            raise ResearchDataError("Unexpected table metadata fields.")
        definition = definitions[item["dataset_id"]]
        if item["columns"] != columns(definition) or item["grain"] != list(definition.grain):
            raise ResearchDataError("Catalogue schema differs from installed v1 model.")
        rows = _integer(item["rows"], minimum=0, maximum=2_000_000)
        size = _integer(item["size_bytes"], minimum=1, maximum=MAX_ARTIFACT)
        first, last = item["first_year"], item["last_year"]
        geo = item["geographies"]
        if rows:
            first = _integer(first, minimum=1800, maximum=2200)
            last = _integer(last, minimum=first, maximum=2200)
        elif first is not None or last is not None:
            raise ResearchDataError("Empty table must not have a year range.")
        if (
            not isinstance(geo, list)
            or len(geo) > 10_000
            or not all(isinstance(code, str) and 0 < len(code) <= 256 for code in geo)
            or geo != sorted(set(geo))
            or (rows > 0) != bool(geo)
        ):
            raise ResearchDataError("Invalid geographical grid coverage.")
        entries.append(
            TableEntry(
                definition,
                identity,
                vintage,
                hash_value(item["parquet_sha256"]),
                size,
                rows,
                first,
                last,
                tuple(geo),
                tuple(source for source in sources if source["dataset_id"] in definition.sources),
                sql.get(definition.name) if definition.layer == "gold" else None,
            )
        )
    return tuple(sorted(entries, key=lambda entry: entry.definition.dataset_id))


@dataclass(frozen=True, slots=True)
class Candidate:
    """Validated model metadata and the physical file selected by its adapter."""

    metadata: dict[str, Any]
    path: Path


def _immutable_put(store: BlobStore, key: str, payload: bytes, maximum: int) -> bool:
    """Reuse exact bytes or publish and read back; never knowingly overwrite drift."""
    if store.exists(key):
        if _read(store, key, maximum) != payload:
            raise ResearchDataError("Existing immutable archive object differs.")
        return False
    result = store.put_bytes(key, payload)
    if result.size_bytes != len(payload) or _read(store, key, maximum) != payload:
        raise ResearchDataError("Archive read-back differs from written bytes.")
    return True


def publish_catalogue(
    store: BlobStore,
    manifest: dict[str, Any],
    candidates: tuple[Candidate, ...],
) -> dict[str, object]:
    """Verify all candidate metadata, archive bytes, then expose the complete catalogue."""
    raw = canonical(manifest)
    identity = sha256(raw)
    entries = parse_manifest(raw, identity)
    by_id = {item.metadata["dataset_id"]: item for item in candidates}
    if (
        len(candidates) != len(entries)
        or set(by_id) != {entry.definition.dataset_id for entry in entries}
        or manifest["tables"] != [item.metadata for item in candidates]
    ):
        raise ResearchDataError("Candidate inventory differs from manifest.")
    # All local files and existing immutable destinations are checked before any write.
    for entry in entries:
        payload = read_file(by_id[entry.definition.dataset_id].path, MAX_ARTIFACT)
        if len(payload) != entry.size_bytes or sha256(payload) != entry.parquet_sha256:
            raise ResearchDataError("Candidate bytes differ from verified metadata.")
        key = _artifact_key(entry.parquet_sha256)
        if store.exists(key) and _read(store, key, MAX_ARTIFACT) != payload:
            raise ResearchDataError("Existing immutable archive object differs.")
    manifest_key = _catalog_key(identity, generic=manifest["schema_version"] == 2)
    if store.exists(manifest_key) and _read(store, manifest_key, MAX_MANIFEST) != raw:
        raise ResearchDataError("Existing catalogue bytes differ.")
    published = 0
    for entry in entries:
        payload = read_file(by_id[entry.definition.dataset_id].path, MAX_ARTIFACT)
        if len(payload) != entry.size_bytes or sha256(payload) != entry.parquet_sha256:
            raise ResearchDataError("Candidate changed during archival.")
        published += int(
            _immutable_put(store, _artifact_key(entry.parquet_sha256), payload, MAX_ARTIFACT)
        )
    created = _immutable_put(store, manifest_key, raw, MAX_MANIFEST)
    return {
        "catalog_sha256": identity,
        "vintage_sha256": manifest["vintage_sha256"],
        "tables": [entry.describe() for entry in entries],
        "files_published": published,
        "files_reused": len(entries) - published,
        "catalogue_published": created,
    }


def _cache_write(path: Path, payload: bytes, maximum: int) -> None:
    """Atomically publish a verified cache file without replacing existing bytes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix=".research-", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if read_file(path, maximum) != payload:
                raise ResearchDataError("Existing immutable cache file differs.") from None
    finally:
        temporary.unlink(missing_ok=True)


class DataCatalog:
    """Discover archived data; load exact pins via verified local cache or private archive."""

    def __init__(self, cache_root: Path, *, store: BlobStore | None = None) -> None:
        self.cache_root = cache_root.resolve()
        self.store = store

    def _cache_path(self, key: str) -> Path:
        path = self.cache_root / key
        if not path.resolve().is_relative_to(self.cache_root):
            raise ResearchDataError("Cache path escapes its root.")
        return path

    def _get_manifest(self, identity: str, *, generic: bool = False) -> tuple[TableEntry, ...]:
        key = _catalog_key(identity, generic=generic)
        path = self._cache_path(key)
        existing = path.exists() or path.is_symlink()
        if existing:
            raw = read_file(path, MAX_MANIFEST)
        else:
            if self.store is None:
                raise ResearchDataError("Pinned catalogue is not in the offline cache.")
            raw = _read(self.store, key, MAX_MANIFEST)
        entries = parse_manifest(raw, identity)
        if any((entry.generic_details is not None) != generic for entry in entries):
            raise ResearchDataError("Catalogue is in the wrong version namespace.")
        if not existing:
            _cache_write(path, raw, MAX_MANIFEST)
        return entries

    def list(self) -> tuple[TableEntry, ...]:
        """Discover both archive versions without selecting an implicit latest."""
        identities: set[tuple[bool, str]] = set()
        for generic, prefix in ((False, CATALOG_PREFIX), (True, GENERIC_CATALOG_PREFIX)):
            directory = self._cache_path(prefix)
            if directory.exists():
                identities.update(
                    (generic, hash_value(path.stem)) for path in directory.glob("*.json")
                )
            if self.store is not None:
                objects = self.store.list_objects(prefix + "/")
                if len(objects) > MAX_CATALOGUES:
                    raise ResearchDataError("Catalogue discovery exceeds its manifest budget.")
                for obj in objects:
                    if not obj.key.startswith(prefix + "/"):
                        continue
                    match = re.fullmatch(prefix + r"/([0-9a-f]{64})\.json", obj.key)
                    if match is None or obj.size_bytes > MAX_MANIFEST:
                        raise ResearchDataError("Unexpected catalogue object.")
                    identities.add((generic, match.group(1)))
        if len(identities) > MAX_CATALOGUES:
            raise ResearchDataError("Catalogue discovery exceeds its manifest budget.")
        return tuple(
            entry
            for generic, identity in sorted(identities)
            for entry in self._get_manifest(identity, generic=generic)
        )

    def search(self, query: str) -> tuple[TableEntry, ...]:
        """Search names, descriptions, columns, units and canonical dataset IDs."""
        terms = query.lower().split()
        return tuple(
            entry
            for entry in self.list()
            if all(
                term in json.dumps(entry.describe(), ensure_ascii=False).lower() for term in terms
            )
        )

    def load(self, pin: DatasetPin) -> ResolvedDataset:
        """Resolve exact dependencies; offline cache wins, corruption never falls back."""
        pin.validate()
        entries = self._get_manifest(
            pin.catalog_sha256, generic=pin.dataset_id not in registry.definitions()
        )
        matching = [item for item in entries if item.definition.dataset_id == pin.dataset_id]
        if len(matching) != 1 or matching[0].parquet_sha256 != pin.parquet_sha256:
            raise ResearchDataError("Article pin differs from the exact catalogue.")
        entry = matching[0]
        if not set(pin.columns) <= {name for name, _ in entry.definition.columns}:
            raise ResearchDataError("Invalid column selection for the pinned schema.")
        key = _artifact_key(entry.parquet_sha256)
        path = self._cache_path(key)
        existing = path.exists() or path.is_symlink()
        if existing:
            payload = read_file(path, entry.size_bytes)
        else:
            if self.store is None:
                raise ResearchDataError("Pinned table is not in the offline cache.")
            payload = _read(self.store, key, entry.size_bytes)
        if len(payload) != entry.size_bytes or sha256(payload) != entry.parquet_sha256:
            raise ResearchDataError("Parquet checksum or size differs from the selected version.")
        if not existing:
            _cache_write(path, payload, entry.size_bytes)
        return ResolvedDataset(
            entry, path, pin.columns or tuple(name for name, _ in entry.definition.columns)
        )
