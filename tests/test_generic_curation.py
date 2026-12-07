"""Exercise declarative Silver curation against real local DuckDB and pinned inputs."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from data_platform_lakehouse.curation.cli import main
from data_platform_lakehouse.curation.generic import CurationError, curate, read_plan
from data_platform_lakehouse.raw.inventory import Inventory, InventoryFile
from data_platform_lakehouse.raw.mirror import RawPin, RawResolver


def _fixture(
    root: Path, payloads: list[bytes], kind: str = "csv"
) -> tuple[Inventory, RawResolver, Path]:
    inputs: list[InventoryFile] = []
    cache = root / "cache"
    for index, payload in enumerate(payloads):
        pin = RawPin(hashlib.sha256(payload).hexdigest(), len(payload))
        target = cache / pin.key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        inputs.append(InventoryFile("example", f"datasets/example/raw/{index}", pin))
    inventory = Inventory("a" * 40, "b" * 64, "c" * 64, tuple(inputs))
    recipe = root / "recipe.json"
    recipe.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "tables": [
                    {
                        "dataset_id": "example.observations",
                        "sources": [item.path for item in inputs],
                        "format": kind,
                        "columns": [
                            {"name": "year", "type": "INTEGER", "nullable": False},
                            {"name": "value", "type": "DOUBLE", "nullable": True},
                        ],
                        "grain": ["year"],
                        "expected_rows": 2,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    return inventory, RawResolver(cache), recipe


@pytest.mark.parametrize(
    ("kind", "payloads"),
    [
        ("csv", [b"year,value\n2020,1.5\n", b"year,value\n2021,\n"]),
        ("csv.gz", [gzip.compress(b"year,value\n2020,1.5\n2021,\n")]),
        ("json", [b'[{"year":2020,"value":1.5},{"year":2021,"value":null}]']),
        ("jsonl", [b'{"year":2020,"value":1.5}\n{"year":2021,"value":null}\n']),
    ],
)
def test_curate_formats_and_replay(tmp_path: Path, kind: str, payloads: list[bytes]) -> None:
    duckdb = pytest.importorskip("duckdb")
    inventory, resolver, recipe = _fixture(tmp_path, payloads, kind)
    plan = read_plan(recipe, inventory)
    output = tmp_path / "silver"
    result = curate(plan, resolver, output)
    manifest_path = output / str(result["manifest"])
    assert hashlib.sha256(manifest_path.read_bytes()).hexdigest() == result["manifest_sha256"]
    manifest = json.loads(manifest_path.read_bytes())
    table = manifest["tables"][0]
    assert table["rows"] == 2
    artifact = output / table["artifact"]
    assert hashlib.sha256(artifact.read_bytes()).hexdigest() == table["parquet_sha256"]
    with duckdb.connect(":memory:") as connection:
        query = "SELECT * FROM read_parquet(?) ORDER BY year"
        assert connection.execute(query, [str(artifact)]).fetchall() == [(2020, 1.5), (2021, None)]
    assert curate(plan, resolver, output) == result


def test_parquet_input(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    source = tmp_path / "source.parquet"
    with duckdb.connect(":memory:") as connection:
        connection.execute(
            "COPY (SELECT 2020::INTEGER AS year, 1.5::DOUBLE AS value "
            "UNION ALL SELECT 2021, NULL::DOUBLE) TO ? (FORMAT PARQUET)",
            [str(source)],
        )
    inventory, resolver, recipe = _fixture(tmp_path, [source.read_bytes()], "parquet")
    result = curate(read_plan(recipe, inventory), resolver, tmp_path / "silver")
    assert result["table_count"] == 1


@pytest.mark.parametrize(
    "payload",
    [
        b"value,year\n1,2020\n2,2021\n",
        b"year,value\n2020,1\n2020,2\n",
        b"year,value\n,1\n2021,2\n",
        b"year,value\n2020,inf\n2021,2\n",
        b"year,value\n2020,1\n",
        b"year,value\n2020,not-a-number\n2021,2\n",
    ],
)
def test_quality_failure_never_publishes_manifest(tmp_path: Path, payload: bytes) -> None:
    duckdb = pytest.importorskip("duckdb")
    inventory, resolver, recipe = _fixture(tmp_path, [payload])
    output = tmp_path / "silver"
    with pytest.raises((CurationError, duckdb.Error)):
        curate(read_plan(recipe, inventory), resolver, output)
    assert not list(output.glob("manifests/*"))
    assert not list(output.glob("parquet/*"))


@pytest.mark.parametrize("field", ["sources", "grain", "columns"])
def test_invalid_recipe_preflight(tmp_path: Path, field: str) -> None:
    inventory, _, recipe = _fixture(tmp_path, [b"year,value\n2020,1\n"])
    raw = json.loads(recipe.read_bytes())
    raw["tables"][0][field] = ["not-in-model"]
    recipe.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(CurationError):
        read_plan(recipe, inventory)


def test_cli_plan_has_no_writes_or_network(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    inventory, _, recipe = _fixture(tmp_path, [b"year,value\n2020,1\n"])
    manifest = tmp_path / "inventory.json"
    catalog = tmp_path / "catalog.json"
    manifest.write_text(
        json.dumps(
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
        ),
        encoding="utf-8",
    )
    catalog.write_text(
        json.dumps(
            {"schema_version": 1, "datasets": [{"id": "example", "path": "datasets/example"}]}
        ),
        encoding="utf-8",
    )
    with patch("data_platform_lakehouse.curation.cli.open_registry_mirror") as mirror:
        main(
            [
                "--recipe",
                str(recipe),
                "--manifest",
                str(manifest),
                "--catalog",
                str(catalog),
                "--commit",
                inventory.commit,
                "--backend",
                "r2",
                "--plan",
            ],
            environ={},
        )
        mirror.assert_not_called()
    assert json.loads(capsys.readouterr().out)["writes"] is False
