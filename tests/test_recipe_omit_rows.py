"""The recipe's ``omit_rows_without``: rows with no value in the listed columns are left out."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from test_generic_archive import _batch, _prepared
from test_generic_curation import _fixture

from data_platform_lakehouse.archive.catalogue import DataCatalog, publish_catalogue
from data_platform_lakehouse.archive.generic import _TABLE_FIELDS
from data_platform_lakehouse.curation.generic import (
    CurationError,
    curate,
    read_plan,
    validate_silver_rows,
)
from data_platform_lakehouse.raw.inventory import Inventory
from data_platform_lakehouse.raw.mirror import RawResolver

duckdb = pytest.importorskip("duckdb")

COLUMNS = [
    {"name": "year", "type": "INTEGER", "nullable": False},
    {"name": "gdppc", "type": "DOUBLE", "nullable": True},
    {"name": "pop", "type": "DOUBLE", "nullable": True},
]
# Two rows have neither value; the others have one value or both.
PAYLOAD = b"year,gdppc,pop\n2018,,\n2019,1.5,\n2020,,10\n2021,2.5,11\n2022,,\n"
ALL = [
    (2018, None, None),
    (2019, 1.5, None),
    (2020, None, 10.0),
    (2021, 2.5, 11.0),
    (2022, None, None),
]


def _recipe(root: Path, **table: object) -> tuple[Inventory, RawResolver, Path]:
    inventory, resolver, recipe = _fixture(root, [PAYLOAD])
    model = json.loads(recipe.read_bytes())
    model["tables"][0].update({"columns": COLUMNS, **table})
    recipe.write_text(json.dumps(model), encoding="utf-8")
    return inventory, resolver, recipe


def _rows(path: Path) -> list[tuple[object, ...]]:
    with duckdb.connect(":memory:") as connection:
        query = "SELECT * FROM read_parquet(?) ORDER BY year"
        return [tuple(row) for row in connection.execute(query, [str(path)]).fetchall()]


@pytest.mark.parametrize(
    ("omit", "kept"),
    [
        (["gdppc", "pop"], [row for row in ALL if row[1] is not None or row[2] is not None]),
        (["gdppc"], [row for row in ALL if row[1] is not None]),
        (["pop"], [row for row in ALL if row[2] is not None]),
    ],
)
def test_only_rows_without_every_listed_value_are_omitted(
    tmp_path: Path, omit: list[str], kept: list[tuple[object, ...]]
) -> None:
    inventory, resolver, recipe = _recipe(tmp_path, omit_rows_without=omit, expected_rows=len(kept))
    plan = read_plan(recipe, inventory)
    assert plan.tables[0].omit_rows_without == tuple(omit)
    output = tmp_path / "silver"
    result = curate(plan, resolver, output)
    assert result["omitted_rows"] == {"example.observations": len(ALL) - len(kept)}
    manifest = json.loads((output / str(result["manifest"])).read_bytes())
    (table,) = manifest["tables"]
    # The published entry keeps the shape every existing catalogue reader checks.
    assert set(table) == _TABLE_FIELDS
    assert table["model_version"] == 1 and table["rows"] == len(kept)
    assert _rows(output / table["artifact"]) == kept
    assert curate(plan, resolver, output) == result


def test_without_the_field_nothing_is_omitted_and_the_result_is_unchanged(tmp_path: Path) -> None:
    inventory, resolver, recipe = _recipe(tmp_path, expected_rows=len(ALL))
    plan = read_plan(recipe, inventory)
    assert plan.tables[0].omit_rows_without == ()
    result = curate(plan, resolver, tmp_path / "silver")
    assert list(result) == ["manifest_sha256", "manifest", "table_count", "tables"]
    assert result["tables"][0]["rows"] == len(ALL)  # type: ignore[index]


def test_expected_rows_count_the_rows_kept(tmp_path: Path) -> None:
    inventory, resolver, recipe = _recipe(
        tmp_path, omit_rows_without=["gdppc", "pop"], expected_rows=len(ALL)
    )
    output = tmp_path / "silver"
    with pytest.raises(CurationError, match="unexpected row count"):
        curate(read_plan(recipe, inventory), resolver, output)
    assert not list(output.glob("manifests/*"))
    assert not list(output.glob("parquet/*"))


@pytest.mark.parametrize(
    "omit",
    [
        [],
        "gdppc",
        ["gdppc", "gdppc"],
        ["year"],  # nonnullable, and the grain
        ["missing"],
        [1],
        [""],
    ],
)
def test_invalid_omitted_columns_fail_before_any_data_access(tmp_path: Path, omit: object) -> None:
    inventory, _, recipe = _recipe(tmp_path, omit_rows_without=omit, expected_rows=3)
    with pytest.raises(CurationError):
        read_plan(recipe, inventory)


def test_remaining_omitted_rows_fail_the_quality_gate(tmp_path: Path) -> None:
    # The archive and partition steps re-check published Parquet through this gate.
    inventory, _, recipe = _recipe(tmp_path, omit_rows_without=["gdppc", "pop"], expected_rows=5)
    table = read_plan(recipe, inventory).tables[0]
    with duckdb.connect(":memory:") as connection:
        connection.execute(
            "CREATE TEMP TABLE silver_rows AS SELECT * FROM (VALUES "
            + ", ".join(
                f"({year}::INTEGER, {'NULL' if g is None else g}::DOUBLE, "
                f"{'NULL' if p is None else p}::DOUBLE)"
                for year, g, p in ALL
            )
            + ") AS rows(year, gdppc, pop)"
        )
        with pytest.raises(CurationError, match="omits remain"):
            validate_silver_rows(connection, table)
        connection.execute("DELETE FROM silver_rows WHERE gdppc IS NULL AND pop IS NULL")
        with pytest.raises(CurationError, match="unexpected row count"):
            validate_silver_rows(connection, table)


def test_published_catalogue_reads_back_the_kept_rows(tmp_path: Path) -> None:
    kept = [row for row in ALL if row[1] is not None or row[2] is not None]
    arguments = _batch(
        tmp_path,
        PAYLOAD,
        table={"columns": COLUMNS, "omit_rows_without": ["gdppc", "pop"], "expected_rows": 3},
    )
    manifest, candidates = _prepared(arguments)
    store = LocalBlobStore(tmp_path / "archive")
    assert publish_catalogue(store, manifest, candidates)["files_published"] == 1
    catalog = DataCatalog(tmp_path / "reader-cache", store=store)
    (entry,) = catalog.search("example.observations")
    assert entry.rows == len(kept)
    assert _rows(catalog.load(entry.pin(("year", "gdppc", "pop"))).path) == kept
