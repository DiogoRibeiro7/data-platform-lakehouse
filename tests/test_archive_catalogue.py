"""The v1 research catalogue: publication, discovery, exact pins and the verified offline cache.

The lab builds its catalogue for these tests with its ONS curation and adapter, which stay in the
lab. Here the catalogue they produce at the source commit (one manifest and its three Parquet
files) is committed under ``tests/fixtures/archive_v1``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore

from data_platform_lakehouse.archive.catalogue import (
    ARTIFACT_PREFIX,
    CATALOG_PREFIX,
    Candidate,
    DataCatalog,
    DatasetPin,
    ResearchDataError,
    canonical,
    parse_manifest,
    publish_catalogue,
    sha256,
)
from data_platform_lakehouse.archive.models_v1 import DEFINITIONS

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "archive_v1"
IDENTITY = "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"


def _candidates() -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    manifest = json.loads((FIXTURE / CATALOG_PREFIX / f"{IDENTITY}.json").read_bytes())
    return manifest, tuple(
        Candidate(table, FIXTURE / ARTIFACT_PREFIX / f"{table['parquet_sha256']}.parquet")
        for table in manifest["tables"]
    )


def _archive(tmp_path: Path) -> tuple[LocalBlobStore, dict[str, object]]:
    manifest, candidates = _candidates()
    archive = LocalBlobStore(tmp_path / "archive")
    result = publish_catalogue(archive, manifest, candidates)
    assert result["files_published"] == 3 and result["catalogue_published"] is True
    again = publish_catalogue(archive, manifest, candidates)
    assert again["catalog_sha256"] == result["catalog_sha256"] == IDENTITY
    assert again["files_reused"] == 3 and again["catalogue_published"] is False
    return archive, result


def test_models_are_not_available_data(tmp_path: Path) -> None:
    assert len(DEFINITIONS) == 13
    assert DataCatalog(tmp_path / "unused").list() == ()
    assert not (tmp_path / "unused").exists()


def test_ons_archive_search_pin_and_offline_cache(tmp_path: Path) -> None:
    archive, _ = _archive(tmp_path)
    root = tmp_path / "cache"
    catalog = DataCatalog(root, store=archive)
    entries = catalog.search("unweighted")
    assert len(entries) == 1
    entry = entries[0]
    assert entry.definition.dataset_id == "ons-pay.geography_year"
    assert (entry.rows, entry.first_year, entry.last_year) == (5, 2022, 2025)
    assert entry.geographies == ("Local Authority District", "Region")
    pin = entry.pin(("geography", "pay_year", "median_area_weekly_pay_gbp"))
    resolved = catalog.load(pin)
    assert sha256(resolved.path.read_bytes()) == pin.parquet_sha256
    assert resolved.selected_columns == pin.columns
    offline = DataCatalog(root)
    with patch(
        "data_platform_lakehouse.archive.catalogue._read",
        side_effect=AssertionError("unexpected archive read"),
    ):
        assert offline.load(pin).path == resolved.path
        assert catalog.load(pin).path == resolved.path
    # An existing corrupted cache is never silently replaced from the archive.
    resolved.path.write_bytes(b"corrupt")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        catalog.load(pin)
    assert resolved.path.read_bytes() == b"corrupt"


def test_archive_refuses_drift_and_missing_objects(tmp_path: Path) -> None:
    archive, result = _archive(tmp_path)
    identity = str(result["catalog_sha256"])
    manifest_path = archive.root / f"{CATALOG_PREFIX}/{identity}.json"
    raw = manifest_path.read_bytes()
    with pytest.raises(ResearchDataError, match="checksum"):
        parse_manifest(raw + b" ", identity)
    document = json.loads(raw)
    document["tables"].pop()
    malformed = canonical(document)
    with pytest.raises(ResearchDataError, match="inventory"):
        parse_manifest(malformed, sha256(malformed))
    catalog = DataCatalog(tmp_path / "cache", store=archive)
    (entry,) = catalog.search("unweighted")
    artifact = archive.root / f"{ARTIFACT_PREFIX}/{entry.parquet_sha256}.parquet"
    artifact.write_bytes(b"corrupt")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        catalog.load(entry.pin())
    assert not (catalog.cache_root / f"{ARTIFACT_PREFIX}/{entry.parquet_sha256}.parquet").exists()


def test_the_committed_catalogue_is_canonical_and_its_tables_are_verified() -> None:
    raw = (FIXTURE / CATALOG_PREFIX / f"{IDENTITY}.json").read_bytes()
    assert sha256(raw) == IDENTITY and canonical(json.loads(raw)) == raw
    entries = parse_manifest(raw, IDENTITY)
    assert [entry.definition for entry in entries] == [
        DEFINITIONS["ons-pay.geography_year"],
        DEFINITIONS["ons-pay.local_authority_yoy"],
        DEFINITIONS["ons-pay.observations"],
    ]
    for entry in entries:
        payload = (FIXTURE / ARTIFACT_PREFIX / f"{entry.parquet_sha256}.parquet").read_bytes()
        assert (len(payload), sha256(payload)) == (entry.size_bytes, entry.parquet_sha256)


def test_the_committed_tables_hold_what_their_manifest_describes() -> None:
    """The schema, rows, years and geographies the manifest records, read back with DuckDB."""
    duckdb = pytest.importorskip("duckdb")
    raw = (FIXTURE / CATALOG_PREFIX / f"{IDENTITY}.json").read_bytes()
    connection = duckdb.connect(":memory:")
    try:
        for entry in parse_manifest(raw, IDENTITY):
            definition = entry.definition
            path = str(FIXTURE / ARTIFACT_PREFIX / f"{entry.parquet_sha256}.parquet")
            connection.execute(
                "CREATE OR REPLACE TEMP TABLE t AS SELECT * FROM read_parquet(?)", [path]
            )
            fields = connection.execute("DESCRIBE t").fetchall()
            assert tuple((row[0], row[1]) for row in fields) == definition.columns
            year, geography = definition.year_column, definition.geography_column
            summary = connection.execute(
                f"SELECT count(*), min({year}), max({year}) FROM t"
            ).fetchone()
            assert summary == (entry.rows, entry.first_year, entry.last_year)
            codes = connection.execute(f"SELECT DISTINCT {geography} FROM t ORDER BY 1").fetchall()
            assert tuple(row[0] for row in codes) == entry.geographies
    finally:
        connection.close()


def test_a_pin_names_one_exact_table_of_one_exact_catalogue(tmp_path: Path) -> None:
    archive, _ = _archive(tmp_path)
    catalog = DataCatalog(tmp_path / "cache", store=archive)
    entries = {entry.definition.name: entry for entry in catalog.list()}
    geography = entries["geography_year"]
    with pytest.raises(ResearchDataError, match="differs from the exact catalogue"):
        catalog.load(
            DatasetPin("ons-pay.geography_year", IDENTITY, entries["observations"].parquet_sha256)
        )
    with pytest.raises(ResearchDataError, match="Invalid column selection"):
        geography.pin(("area_code",))
    with pytest.raises(ResearchDataError, match="SHA-256"):
        DatasetPin("ons-pay.geography_year", "latest", geography.parquet_sha256).validate()
    with pytest.raises(ResearchDataError, match="offline cache"):
        DataCatalog(tmp_path / "empty").load(geography.pin())
