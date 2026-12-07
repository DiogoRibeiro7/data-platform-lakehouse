"""Publish and resolve bounded Parquet shards from independently verified Silver batches."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Any, cast

from data_platform_core.storage.store import BlobStore

from data_platform_lakehouse.archive.catalogue import (
    MAX_ARTIFACT,
    MAX_CATALOGUES,
    MAX_MANIFEST,
    DataCatalog,
    ResearchDataError,
    TableEntry,
    _artifact_key,
    _cache_write,
    _immutable_put,
    _read,
    canonical,
    hash_value,
    read_file,
    sha256,
)
from data_platform_lakehouse.archive.generic import parse_generic_manifest
from data_platform_lakehouse.curation.generic import (
    Connection,
    Plan,
    Table,
    _count,
    _digest,
    _identifier,
    validate_silver_rows,
)
from data_platform_lakehouse.raw.mirror import RawPin, verify_raw_stream

PARTITION_PREFIX = "catalog/v3"
MAX_SHARDS = 1024
MAX_SOURCE_BYTES = 2**63 - 1
DEFAULT_ROWS = 250_000


def _integer(value: object, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ResearchDataError("Invalid partition count, value or byte size.")
    return value


def _object(value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ResearchDataError("Invalid partition metadata object.")
    return cast(dict[str, Any], value)


def _items(value: object) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not value:
        raise ResearchDataError("Expected a nonempty partition inventory.")
    return [_object(item) for item in value]


@dataclass(frozen=True, slots=True)
class Shard:
    """One exact independently bounded Parquet object."""

    value: int
    part: int
    rows: int
    sha256: str
    size_bytes: int

    def describe(self) -> dict[str, object]:
        return {
            "value": self.value,
            "part": self.part,
            "rows": self.rows,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
        }


@dataclass(frozen=True, slots=True)
class PartitionedEntry:
    """One complete table version, identified by its ordered shard inventory."""

    source: TableEntry
    partition_column: str
    partition_set_sha256: str
    shards: tuple[Shard, ...]

    def describe(self) -> dict[str, object]:
        metadata = self.source.describe()
        metadata.pop("parquet_sha256")
        return {
            **metadata,
            "state": "archived_partitioned_parquet",
            "source_parquet_sha256": self.source.parquet_sha256,
            "partition_set_sha256": self.partition_set_sha256,
            "partition_column": self.partition_column,
            "partition_values": sorted({shard.value for shard in self.shards}),
            "shard_count": len(self.shards),
            "size_bytes": sum(shard.size_bytes for shard in self.shards),
        }


def _set_hash(column: str, shards: tuple[Shard, ...]) -> str:
    return sha256(canonical({"column": column, "shards": [shard.describe() for shard in shards]}))


def _manifest_key(identity: str) -> str:
    return f"{PARTITION_PREFIX}/{hash_value(identity)}.json"


def _parse_shards(raw: object, rows: int) -> tuple[Shard, ...]:
    items = _items(raw)
    if len(items) > MAX_SHARDS:
        raise ResearchDataError("Partition inventory exceeds its shard budget.")
    shards: list[Shard] = []
    next_part: dict[int, int] = {}
    seen: set[str] = set()
    for item in items:
        if set(item) != {"value", "part", "rows", "sha256", "size_bytes"}:
            raise ResearchDataError("Unexpected shard metadata.")
        shard = Shard(
            _integer(item["value"], -(2**63), 2**63 - 1),
            _integer(item["part"], 0, MAX_SHARDS - 1),
            _integer(item["rows"], 1, rows),
            hash_value(item["sha256"]),
            _integer(item["size_bytes"], 1, MAX_ARTIFACT),
        )
        if (
            shard.sha256 in seen
            or shard.part != next_part.get(shard.value, 0)
            or (shards and shard.value < shards[-1].value)
        ):
            raise ResearchDataError("Duplicate or unordered partition shard.")
        seen.add(shard.sha256)
        next_part[shard.value] = shard.part + 1
        shards.append(shard)
    if sum(shard.rows for shard in shards) != rows:
        raise ResearchDataError("Partition row counts differ from the original table.")
    return tuple(shards)


def parse_partitioned(raw: bytes, identity: str) -> tuple[PartitionedEntry, ...]:
    """Validate a versioned partition catalogue without importing an analytical engine."""
    if len(raw) > MAX_MANIFEST or sha256(raw) != hash_value(identity):
        raise ResearchDataError("Partition catalogue checksum or byte budget differs.")
    value = _object(json.loads(raw))
    if (
        set(value) != {"schema_version", "family", "curation", "tables"}
        or type(value["schema_version"]) is not int
        or value["schema_version"] != 3
        or value["family"] != "partitioned-silver"
        or canonical(value) != raw
    ):
        raise ResearchDataError("Invalid partition catalogue envelope.")
    curation = _object(value["curation"])
    sources = parse_generic_manifest(curation, identity, max_artifact_bytes=MAX_SOURCE_BYTES)
    by_id = {entry.definition.dataset_id: entry for entry in sources}
    entries: list[PartitionedEntry] = []
    sizes: dict[str, int] = {}
    total_shards = 0
    for item in _items(value["tables"]):
        if set(item) != {"dataset_id", "column", "partition_set_sha256", "shards"}:
            raise ResearchDataError("Unexpected partitioned table metadata.")
        dataset = item["dataset_id"]
        column = item["column"]
        if not isinstance(dataset, str) or not isinstance(column, str) or dataset not in by_id:
            raise ResearchDataError("Unknown or duplicate partitioned table.")
        source = by_id.pop(dataset)
        nullable = {
            field["name"]: field["nullable"]
            for field in _items((source.generic_details or {})["columns"])
        }
        if (
            dict(source.definition.columns).get(column) not in {"BIGINT", "INTEGER"}
            or nullable.get(column) is not False
        ):
            raise ResearchDataError("Partition column must be a nonnullable integer.")
        shards = _parse_shards(item["shards"], source.rows)
        digest = hash_value(item["partition_set_sha256"])
        if _set_hash(column, shards) != digest:
            raise ResearchDataError("Partition set identity differs.")
        for shard in shards:
            if sizes.setdefault(shard.sha256, shard.size_bytes) != shard.size_bytes:
                raise ResearchDataError("Conflicting shard sizes.")
        total_shards += len(shards)
        entries.append(PartitionedEntry(source, column, digest, shards))
    if by_id or total_shards > MAX_SHARDS:
        raise ResearchDataError("Incomplete partitioned batch or shard budget exceeded.")
    return tuple(sorted(entries, key=lambda entry: entry.source.definition.dataset_id))


def _verify_source(path: Path, entry: TableEntry) -> None:
    if path.is_symlink() or not path.is_file():
        raise ResearchDataError("Expected a regular local Silver artifact.")
    with path.open("rb") as stream:
        verify_raw_stream(stream, RawPin(entry.parquet_sha256, entry.size_bytes))


def _write_range(
    connection: Connection,
    stage: Path,
    columns: str,
    ordinal: str,
    value: int,
    start: int,
    end: int,
    shards: list[Shard],
    paths: list[Path],
    part: int,
    max_bytes: int,
    remaining: int,
) -> int:
    """Bisect oversized row ranges until each physical file fits the byte budget."""
    if len(shards) >= remaining:
        raise ResearchDataError("Partition batch exceeds its shard budget.")
    path = stage / f"shard-{len(shards)}.parquet"
    connection.execute(
        f"COPY (SELECT {columns} FROM ranked WHERE {ordinal} BETWEEN {start} AND {end} "
        f"ORDER BY {ordinal}) TO ? (FORMAT PARQUET, COMPRESSION zstd)",
        [str(path)],
    )
    digest, size = _digest(path)
    if size > max_bytes:
        path.unlink()
        if start == end:
            raise ResearchDataError("A single row exceeds the shard byte budget.")
        middle = (start + end) // 2
        part = _write_range(
            connection,
            stage,
            columns,
            ordinal,
            value,
            start,
            middle,
            shards,
            paths,
            part,
            max_bytes,
            remaining,
        )
        return _write_range(
            connection,
            stage,
            columns,
            ordinal,
            value,
            middle + 1,
            end,
            shards,
            paths,
            part,
            max_bytes,
            remaining,
        )
    count = _count(connection, "SELECT count(*) FROM read_parquet(?)", [str(path)])
    if count != end - start + 1:
        raise ResearchDataError("Partition shard row count differs.")
    shards.append(Shard(value, part, count, digest, size))
    paths.append(path)
    return part + 1


def _split_table(
    connection: Connection,
    table: Table,
    entry: TableEntry,
    column: str,
    source: Path,
    stage: Path,
    rows_per_shard: int,
    max_bytes: int,
    remaining: int,
) -> tuple[tuple[Shard, ...], tuple[Path, ...]]:
    _verify_source(source, entry)
    connection.execute("DROP TABLE IF EXISTS silver_rows")
    connection.execute("DROP TABLE IF EXISTS ranked")
    connection.execute(
        "CREATE TEMP TABLE silver_rows AS SELECT * FROM read_parquet(?)", [str(source)]
    )
    if validate_silver_rows(connection, table) != entry.rows:
        raise ResearchDataError("Original Silver rows differ from their receipt.")

    # The reviewed recipe supplies allowlisted identifiers; row boundaries are integers.
    names = {field.name.casefold() for field in table.columns}
    ordinal_name = "_dpl_ordinal"
    while ordinal_name.casefold() in names:
        ordinal_name += "_"
    ordinal = _identifier(ordinal_name)
    key = _identifier(column)
    columns = ", ".join(_identifier(field.name) for field in table.columns)
    order = ", ".join(_identifier(name) for name in (column, *table.grain))
    connection.execute(
        f"CREATE TEMP TABLE ranked AS SELECT *, row_number() OVER (ORDER BY {order}) "
        f"AS {ordinal} FROM silver_rows"
    )
    groups = connection.execute(
        f"SELECT {key}, min({ordinal}), max({ordinal}) FROM ranked "
        f"GROUP BY {key} ORDER BY {key} LIMIT {MAX_SHARDS + 1}"
    ).fetchall()
    if len(groups) > remaining:
        raise ResearchDataError("Partition column has too many distinct values.")
    shards: list[Shard] = []
    paths: list[Path] = []
    stage.mkdir()
    for group in groups:
        value = _integer(group[0], -(2**63), 2**63 - 1)
        first = _integer(group[1], 1, entry.rows)
        last = _integer(group[2], first, entry.rows)
        part = 0
        for start in range(first, last + 1, rows_per_shard):
            end = min(start + rows_per_shard - 1, last)
            part = _write_range(
                connection,
                stage,
                columns,
                ordinal,
                value,
                start,
                end,
                shards,
                paths,
                part,
                max_bytes,
                remaining,
            )
    # Verify both partition labels and full multiset equality before publication.
    for shard, path in zip(shards, paths, strict=True):
        observed = connection.execute(
            f"SELECT count(*), min({key}), max({key}) FROM read_parquet(?)", [str(path)]
        ).fetchone()
        if observed != (shard.rows, shard.value, shard.value):
            raise ResearchDataError("Partition shard contains an incorrect partition value.")
    inputs = [str(path) for path in paths]
    if sum(shard.rows for shard in shards) != entry.rows:
        raise ResearchDataError("Partition row conservation failed.")
    for difference in (
        "SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM read_parquet(?)",
        "SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM silver_rows",
    ):
        if _count(connection, f"SELECT count(*) FROM ({difference})", [inputs]):
            raise ResearchDataError("Partitioned rows differ from original Silver values.")
    _verify_source(source, entry)
    return tuple(shards), tuple(paths)


def prepare_partitioned(
    curation: dict[str, Any],
    plan: Plan,
    root: Path,
    stage: Path,
    partition_columns: dict[str, str],
    *,
    rows_per_shard: int = DEFAULT_ROWS,
    max_bytes: int = MAX_ARTIFACT,
) -> tuple[dict[str, Any], dict[str, Path]]:
    """Stage an entire batch in bounded shards using a disk-backed DuckDB workspace."""
    _integer(rows_per_shard, 1, 1_000_000)
    _integer(max_bytes, 1, MAX_ARTIFACT)
    entries = parse_generic_manifest(
        curation, sha256(canonical(curation)), max_artifact_bytes=MAX_SOURCE_BYTES
    )
    by_id = {entry.definition.dataset_id: entry for entry in entries}
    if set(partition_columns) != by_id.keys() or set(by_id) != {
        table.dataset_id for table in plan.tables
    }:
        raise ResearchDataError("Select exactly one partition column for every table.")
    for table in plan.tables:
        column = partition_columns[table.dataset_id]
        allowed = {
            field.name
            for field in table.columns
            if field.kind in {"INTEGER", "BIGINT"} and not field.nullable
        }
        if column not in allowed:
            raise ResearchDataError("Partition column must be a nonnullable integer.")
    root = root.resolve()
    module = import_module("duckdb")
    connection = cast(
        Connection,
        module.connect(
            str(stage / "work.duckdb"),
            config={"memory_limit": "512MB", "threads": 1, "temp_directory": str(stage / "spill")},
        ),
    )
    try:
        connection.execute("SET autoinstall_known_extensions = false")
        tables: list[dict[str, object]] = []
        paths: dict[str, Path] = {}
        remaining = MAX_SHARDS
        for index, table in enumerate(plan.tables):
            entry = by_id[table.dataset_id]
            source = root / f"parquet/{entry.parquet_sha256}.parquet"
            if not source.resolve().is_relative_to(root):
                raise ResearchDataError("Source artifact escapes its root.")
            column = partition_columns[table.dataset_id]
            shards, shard_paths = _split_table(
                connection,
                table,
                entry,
                column,
                source,
                stage / str(index),
                rows_per_shard,
                max_bytes,
                remaining,
            )
            remaining -= len(shards)
            for shard, path in zip(shards, shard_paths, strict=True):
                paths.setdefault(shard.sha256, path)
            tables.append(
                {
                    "dataset_id": table.dataset_id,
                    "column": column,
                    "partition_set_sha256": _set_hash(column, shards),
                    "shards": [shard.describe() for shard in shards],
                }
            )
        manifest = {
            "schema_version": 3,
            "family": "partitioned-silver",
            "curation": curation,
            "tables": tables,
        }
        raw = canonical(manifest)
        parse_partitioned(raw, sha256(raw))
        return manifest, paths
    finally:
        connection.close()


def _payload(path: Path, digest: str, size: int) -> bytes:
    payload = read_file(path, size)
    if len(payload) != size or sha256(payload) != digest:
        raise ResearchDataError("Partition artifact checksum or size differs.")
    return payload


def publish_partitioned(
    store: BlobStore, manifest: dict[str, Any], paths: dict[str, Path]
) -> dict[str, object]:
    """Archive each bounded shard once and expose the complete catalogue last."""
    raw = canonical(manifest)
    identity = sha256(raw)
    entries = parse_partitioned(raw, identity)
    sizes = {shard.sha256: shard.size_bytes for entry in entries for shard in entry.shards}
    if paths.keys() != sizes.keys():
        raise ResearchDataError("Staged shard inventory differs from catalogue.")
    # Check every local candidate and existing destination before any remote write.
    for digest, size in sorted(sizes.items()):
        payload = _payload(paths[digest], digest, size)
        key = _artifact_key(digest)
        if store.exists(key) and _read(store, key, size) != payload:
            raise ResearchDataError("Existing immutable partition differs.")
    key = _manifest_key(identity)
    if store.exists(key) and _read(store, key, MAX_MANIFEST) != raw:
        raise ResearchDataError("Existing immutable partition catalogue differs.")
    published = 0
    for digest, size in sorted(sizes.items()):
        payload = _payload(paths[digest], digest, size)
        published += int(_immutable_put(store, _artifact_key(digest), payload, size))
    created = _immutable_put(store, key, raw, MAX_MANIFEST)
    return {
        "catalog_sha256": identity,
        "tables": [entry.describe() for entry in entries],
        "shards_published": published,
        "shards_reused": len(sizes) - published,
        "catalogue_published": created,
    }


class PartitionCatalog:
    """Discover and load exact partition sets, using the existing verified file cache."""

    def __init__(self, cache_root: Path, *, store: BlobStore | None = None) -> None:
        self.cache = DataCatalog(cache_root, store=store)
        self.store = store

    def _manifest(self, identity: str) -> tuple[PartitionedEntry, ...]:
        key = _manifest_key(identity)
        path = self.cache._cache_path(key)
        if path.exists() or path.is_symlink():
            return parse_partitioned(read_file(path, MAX_MANIFEST), identity)
        if self.store is None:
            raise ResearchDataError("Partition catalogue is not in the offline cache.")
        raw = _read(self.store, key, MAX_MANIFEST)
        entries = parse_partitioned(raw, identity)
        _cache_write(path, raw, MAX_MANIFEST)
        return entries

    def list(self) -> tuple[PartitionedEntry, ...]:
        identities: set[str] = set()
        directory = self.cache._cache_path(PARTITION_PREFIX)
        if directory.exists():
            identities.update(hash_value(path.stem) for path in directory.glob("*.json"))
        if self.store is not None:
            for obj in self.store.list_objects(PARTITION_PREFIX + "/"):
                if not obj.key.startswith(PARTITION_PREFIX + "/"):
                    continue
                match = re.fullmatch(PARTITION_PREFIX + r"/([0-9a-f]{64})\.json", obj.key)
                if match is None or obj.size_bytes > MAX_MANIFEST:
                    raise ResearchDataError("Unexpected partition catalogue object.")
                identities.add(match.group(1))
        if len(identities) > MAX_CATALOGUES:
            raise ResearchDataError("Partition catalogue discovery exceeds its budget.")
        ordered = sorted(identities)
        return tuple(entry for identity in ordered for entry in self._manifest(identity))

    def search(self, query: str) -> tuple[PartitionedEntry, ...]:
        terms = query.lower().split()
        return tuple(
            entry
            for entry in self.list()
            if all(term in json.dumps(entry.describe()).lower() for term in terms)
        )

    def load(
        self,
        dataset_id: str,
        catalog_sha256: str,
        partition_set_sha256: str,
        *,
        values: tuple[int, ...] = (),
    ) -> dict[str, object]:
        """Resolve only requested partition values, never an implicit latest vintage."""
        digest = hash_value(partition_set_sha256)
        if len(set(values)) != len(values) or any(type(value) is not int for value in values):
            raise ResearchDataError("Partition selections must be unique integers.")
        matches = [
            entry
            for entry in self._manifest(catalog_sha256)
            if entry.source.definition.dataset_id == dataset_id
        ]
        if len(matches) != 1 or matches[0].partition_set_sha256 != digest:
            raise ResearchDataError("Partition pin differs from the exact catalogue.")
        entry = matches[0]
        if not set(values) <= {shard.value for shard in entry.shards}:
            raise ResearchDataError("Requested partition value is absent.")
        selected = tuple(shard for shard in entry.shards if not values or shard.value in values)
        files: list[dict[str, object]] = []
        for shard in selected:
            key = _artifact_key(shard.sha256)
            path = self.cache._cache_path(key)
            if path.exists() or path.is_symlink():
                _payload(path, shard.sha256, shard.size_bytes)
            else:
                if self.store is None:
                    raise ResearchDataError("Partition shard is not in the offline cache.")
                payload = _read(self.store, key, shard.size_bytes)
                if len(payload) != shard.size_bytes or sha256(payload) != shard.sha256:
                    raise ResearchDataError("Partition artifact checksum or size differs.")
                _cache_write(path, payload, shard.size_bytes)
            files.append({**shard.describe(), "path": str(path)})
        return {
            **entry.describe(),
            "selected_values": sorted({shard.value for shard in selected}),
            "selected_rows": sum(shard.rows for shard in selected),
            "selected_bytes": sum(shard.size_bytes for shard in selected),
            "files": files,
        }
