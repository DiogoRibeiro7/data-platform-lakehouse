"""Test real partition generation, independent integrity and selective offline retrieval."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from test_generic_archive import _batch

from data_platform_lakehouse.archive.catalogue import (
    ARTIFACT_PREFIX,
    ResearchDataError,
    canonical,
    sha256,
)
from data_platform_lakehouse.archive.generic import prepare_generic_manifest
from data_platform_lakehouse.archive.partitioned import (
    PartitionCatalog,
    Shard,
    _write_range,
    parse_partitioned,
    prepare_partitioned,
    publish_partitioned,
)
from data_platform_lakehouse.archive.partitioned_cli import main

pytest.importorskip("duckdb")


def _stage(
    root: Path,
    arguments: list[str],
    *,
    column: str = "year",
    max_bytes: int = 64 * 1024 * 1024,
) -> tuple[dict[str, object], dict[str, Path]]:
    values = dict(zip(arguments[::2], arguments[1::2], strict=True))
    source = Path(values["--work-root"])
    curation, plan = prepare_generic_manifest(
        root=source,
        manifest_sha256=values["--curation-manifest-sha256"],
        recipe=Path(values["--recipe"]),
        inventory_manifest=Path(values["--inventory-manifest"]),
        registry_catalog=Path(values["--registry-catalog"]),
        registry_commit=values["--registry-commit"],
    )
    root.mkdir()
    return prepare_partitioned(
        curation,
        plan,
        source,
        root,
        {"example.observations": column},
        rows_per_shard=1,
        max_bytes=max_bytes,
    )


def test_partition_publication_selective_reads_and_offline_replay(tmp_path: Path) -> None:
    import duckdb

    arguments = _batch(tmp_path)
    manifest, paths = _stage(tmp_path / "stage", arguments)
    raw = canonical(manifest)
    identity = sha256(raw)
    (entry,) = parse_partitioned(raw, identity)
    assert len(entry.shards) == 2
    assert [shard.value for shard in entry.shards] == [2020, 2021]
    archive = LocalBlobStore(tmp_path / "archive")
    first = publish_partitioned(archive, manifest, paths)
    second = publish_partitioned(archive, manifest, paths)
    assert first["shards_published"] == 2
    assert second["shards_reused"] == 2
    assert second["catalogue_published"] is False
    cache = tmp_path / "reader-cache"
    catalog = PartitionCatalog(cache, store=archive)
    assert len(catalog.search("example.observations")) == 1
    args = ("example.observations", identity, entry.partition_set_sha256)
    selection = catalog.load(*args, values=(2021,))
    assert selection["selected_rows"] == 1
    assert selection["selected_values"] == [2021]
    assert not (cache / ARTIFACT_PREFIX / f"{entry.shards[0].sha256}.parquet").exists()
    selected_path = cache / ARTIFACT_PREFIX / f"{entry.shards[1].sha256}.parquet"
    with duckdb.connect(":memory:") as connection:
        query = "SELECT year, value FROM read_parquet(?)"
        assert connection.execute(query, [str(selected_path)]).fetchall() == [(2021, None)]
    offline = PartitionCatalog(cache)
    assert offline.load(*args, values=(2021,)) == selection
    with pytest.raises(ResearchDataError, match="offline cache"):
        offline.load(*args, values=(2020,))
    with pytest.raises(ResearchDataError, match="absent"):
        catalog.load(*args, values=(1900,))
    selected_path.write_bytes(b"bad")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        catalog.load(*args, values=(2021,))


def test_partition_manifest_rejects_changed_counts_and_identity(tmp_path: Path) -> None:
    manifest, _ = _stage(tmp_path / "stage", _batch(tmp_path))
    changed = json.loads(canonical(manifest))
    changed["tables"][0]["shards"][0]["rows"] = 2
    raw = canonical(changed)
    with pytest.raises(ResearchDataError, match="row counts"):
        parse_partitioned(raw, sha256(raw))
    changed = json.loads(canonical(manifest))
    changed["tables"][0]["partition_set_sha256"] = "f" * 64
    raw = canonical(changed)
    with pytest.raises(ResearchDataError, match="identity"):
        parse_partitioned(raw, sha256(raw))


def test_partition_invalid_column_or_byte_budget(tmp_path: Path) -> None:
    arguments = _batch(tmp_path)
    with pytest.raises(ResearchDataError, match="nonnullable integer"):
        _stage(tmp_path / "bad-column", arguments, column="value")
    with pytest.raises(ResearchDataError, match="single row"):
        _stage(tmp_path / "bad-budget", arguments, max_bytes=1)


def test_cli_archive_preview_does_not_open_storage(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    args = [
        "archive",
        *_batch(tmp_path),
        "--partition",
        "example.observations=year",
        "--backend",
        "r2",
        "--scratch-root",
        str(tmp_path),
    ]
    with patch("data_platform_lakehouse.archive.partitioned_cli._store") as open_store:
        main(args, environ={})
        open_store.assert_not_called()
    report = json.loads(capsys.readouterr().out)
    assert report["writes"] is False
    assert report["tables"][0]["shard_count"] == 2


def test_corrupt_shard_prevents_any_publication(tmp_path: Path) -> None:
    manifest, paths = _stage(tmp_path / "stage", _batch(tmp_path))
    next(iter(paths.values())).write_bytes(b"bad")
    archive = LocalBlobStore(tmp_path / "archive")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        publish_partitioned(archive, manifest, paths)
    assert archive.list_objects() == []


def test_oversized_group_is_bisected_into_bounded_shards(tmp_path: Path) -> None:
    import duckdb

    with duckdb.connect(":memory:") as connection:
        connection.execute(
            "CREATE TABLE ranked AS SELECT i::INTEGER AS id, 2020::INTEGER AS year, "
            "sha256(i::VARCHAR) AS value, i AS ordinal FROM range(1, 513) t(i)"
        )
        shards: list[Shard] = []
        paths: list[Path] = []
        next_part = _write_range(
            connection,
            tmp_path,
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
        assert next_part == len(shards) > 1
        assert sum(shard.rows for shard in shards) == 512
        assert all(shard.size_bytes <= 4096 for shard in shards)
        inputs = [str(path) for path in paths]
        query = "SELECT count(DISTINCT id) FROM read_parquet(?)"
        assert connection.execute(query, [inputs]).fetchone() == (512,)
