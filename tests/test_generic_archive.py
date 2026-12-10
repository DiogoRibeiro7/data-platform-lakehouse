"""Exercise generic archive publication beside an existing v1 catalogue."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from test_archive_catalogue import _archive
from test_generic_curation import _fixture

from data_platform_lakehouse.archive.catalogue import (
    GENERIC_CATALOG_PREFIX,
    Candidate,
    DataCatalog,
    DatasetPin,
    ResearchDataError,
    canonical,
    parse_manifest,
    publish_catalogue,
    sha256,
)
from data_platform_lakehouse.archive.cli import main
from data_platform_lakehouse.archive.generic import from_generic
from data_platform_lakehouse.curation.generic import curate, read_plan
from data_platform_lakehouse.raw.inventory import read_inventory

pytest.importorskip("duckdb")


def _batch(
    root: Path,
    payload: bytes = b"year,value\n2020,1.5\n2021,\n",
    *,
    kind: str = "csv",
    sheet: str | None = None,
    table: dict[str, object] | None = None,
) -> list[str]:
    inventory, resolver, recipe = _fixture(root, [payload], kind)
    if sheet is not None or table is not None:
        model = json.loads(recipe.read_bytes())
        if sheet is not None:
            model["tables"][0]["sheet"] = sheet
        model["tables"][0].update(table or {})
        recipe.write_bytes(canonical(model))
    manifest = root / "inventory.json"
    manifest.write_bytes(
        canonical(
            {
                "commit": inventory.commit,
                "key_format": "sha256/<sha256 of the file bytes>",
                "files": [
                    {
                        "dataset_id": item.dataset_id,
                        "path": item.path,
                        "sha256": item.pin.sha256,
                        "bytes": item.pin.size_bytes,
                        "key": item.pin.key,
                    }
                    for item in inventory.files
                ],
            }
        )
    )
    catalog = root / "catalog.json"
    catalog.write_bytes(
        canonical(
            {
                "schema_version": 1,
                "datasets": [
                    {
                        "id": "example",
                        "path": "datasets/example",
                        "title": "Example annual observations",
                        "description": "Reviewed source values",
                        "snapshot": "2021",
                        "source": {
                            "publisher": "Example publisher",
                            "url": "https://example.org/source",
                        },
                        "license": {
                            "name": "CC BY 4.0",
                            "url": "https://creativecommons.org/licenses/by/4.0/",
                            "redistribution": "allowed",
                        },
                    }
                ],
            }
        )
    )
    trusted = read_inventory(manifest, catalog, expected_commit=inventory.commit)
    output = root / "silver"
    result = curate(read_plan(recipe, trusted), resolver, output)
    return [
        "--work-root",
        str(output),
        "--curation-manifest-sha256",
        str(result["manifest_sha256"]),
        "--recipe",
        str(recipe),
        "--inventory-manifest",
        str(manifest),
        "--registry-catalog",
        str(catalog),
        "--registry-commit",
        inventory.commit,
    ]


def _prepared(arguments: list[str]) -> tuple[dict[str, object], tuple[Candidate, ...]]:
    values = dict(zip(arguments[::2], arguments[1::2], strict=True))
    return from_generic(
        root=Path(values["--work-root"]),
        manifest_sha256=values["--curation-manifest-sha256"],
        recipe=Path(values["--recipe"]),
        inventory_manifest=Path(values["--inventory-manifest"]),
        registry_catalog=Path(values["--registry-catalog"]),
        registry_commit=values["--registry-commit"],
    )


def test_publish_and_resolve_generic_with_existing_catalogue(tmp_path: Path) -> None:
    arguments = _batch(tmp_path)
    legacy = tmp_path / "legacy"
    legacy.mkdir()
    store, _ = _archive(legacy)
    manifest, candidates = _prepared(arguments)
    first = publish_catalogue(store, manifest, candidates)
    again = publish_catalogue(store, manifest, candidates)
    assert first["files_published"] == 1
    assert again["files_reused"] == 1
    assert again["catalogue_published"] is False
    identity = first["catalog_sha256"]
    assert store.exists(f"{GENERIC_CATALOG_PREFIX}/{identity}.json")
    catalog = DataCatalog(tmp_path / "reader-cache", store=store)
    assert len(catalog.list()) == 4
    (entry,) = catalog.search("example.observations")
    assert entry.rows == 2
    assert entry.describe()["first_year"] is None
    assert entry.sources[0]["license_name"] == "CC BY 4.0"
    pin = entry.pin(("year",))
    resolved = catalog.load(pin)
    assert sha256(resolved.path.read_bytes()) == pin.parquet_sha256
    # The lab resolves an article contract here; contracts belong to data-platform-access.
    offline = DataCatalog(catalog.cache_root)
    assert offline.load(pin).path == resolved.path
    invalid = DatasetPin(pin.dataset_id, pin.catalog_sha256, pin.parquet_sha256, ("missing",))
    with pytest.raises(ResearchDataError, match="column selection"):
        offline.load(invalid)
    resolved.path.write_bytes(b"corrupt")
    with pytest.raises(ResearchDataError, match="checksum or size"):
        catalog.load(pin)


def test_generic_archive_preview_and_explicit_publication(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    arguments = _batch(tmp_path)
    with patch("data_platform_lakehouse.archive.cli._store") as open_store:
        main(["archive-generic", *arguments], environ={})
        open_store.assert_not_called()
    report = json.loads(capsys.readouterr().out)
    assert report["writes"] is False
    archive = tmp_path / "archive"
    main(
        [
            "archive-generic",
            *arguments,
            "--backend",
            "local",
            "--archive-root",
            str(archive),
            "--apply",
        ],
        environ={},
    )
    assert json.loads(capsys.readouterr().out)["catalogue_published"] is True
    assert len(DataCatalog(tmp_path / "cache2", store=LocalBlobStore(archive)).list()) == 1


def test_generic_manifest_rejects_modified_source_pins(tmp_path: Path) -> None:
    manifest, _ = _prepared(_batch(tmp_path))
    changed = json.loads(canonical(manifest))
    changed["tables"][0]["sources"][0]["sha256"] = "f" * 64
    raw = canonical(changed)
    with pytest.raises(ResearchDataError, match="curation manifest"):
        parse_manifest(raw, sha256(raw))


def test_generic_manifest_rejects_unapproved_licence(tmp_path: Path) -> None:
    manifest, _ = _prepared(_batch(tmp_path))
    changed = json.loads(canonical(manifest))
    changed["sources"][0]["redistribution"] = "denied"
    raw = canonical(changed)
    with pytest.raises(ResearchDataError, match="licence"):
        parse_manifest(raw, sha256(raw))


def test_archive_rejects_changed_parquet_and_recipe(tmp_path: Path) -> None:
    arguments = _batch(tmp_path)
    _, candidates = _prepared(arguments)
    candidates[0].path.write_bytes(b"wrong bytes")
    with pytest.raises(ResearchDataError, match="Parquet bytes"):
        _prepared(arguments)
    recipe = tmp_path / "recipe.json"
    recipe.write_bytes(recipe.read_bytes() + b"\n")
    with pytest.raises(ResearchDataError, match="trusted plan"):
        _prepared(arguments)
