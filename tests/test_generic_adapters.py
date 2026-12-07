"""Exercise the reviewed provider adapters: JSON-stat 2.0, World Bank API v2 and SDMX-CSV."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, cast

import pytest

from data_platform_lakehouse.curation.generic import CurationError, curate, read_plan
from data_platform_lakehouse.raw.inventory import Inventory, InventoryFile
from data_platform_lakehouse.raw.mirror import RawPin, RawResolver


def _run(
    tmp_path: Path,
    kind: str,
    payloads: list[bytes],
    columns: list[dict[str, object]],
    grain: list[str],
    rows: int,
) -> list[tuple[object, ...]]:
    duckdb = pytest.importorskip("duckdb")
    cache = tmp_path / "cache"
    inputs = []
    for index, payload in enumerate(payloads):
        pin = RawPin(hashlib.sha256(payload).hexdigest(), len(payload))
        target = cache / pin.key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
        inputs.append(InventoryFile("example", f"datasets/example/raw/{index}", pin))
    inventory = Inventory("a" * 40, "b" * 64, "c" * 64, tuple(inputs))
    recipe = tmp_path / "recipe.json"
    recipe.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "tables": [
                    {
                        "dataset_id": "example.adapted",
                        "sources": [item.path for item in inputs],
                        "format": kind,
                        "columns": columns,
                        "grain": grain,
                        "expected_rows": rows,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    result = curate(read_plan(recipe, inventory), RawResolver(cache), tmp_path / "silver")
    table = cast(list[dict[str, Any]], result["tables"])[0]
    with duckdb.connect(":memory:") as connection:
        order = ", ".join(f'"{name}"' for name in grain)
        query = f"SELECT * FROM read_parquet(?) ORDER BY {order}"
        artifact = tmp_path / "silver" / table["artifact"]
        found: list[tuple[object, ...]] = connection.execute(query, [str(artifact)]).fetchall()
        return found


def _col(name: str, kind: str, nullable: bool = False) -> dict[str, object]:
    return {"name": name, "type": kind, "nullable": nullable}


JSONSTAT_COLUMNS = [
    _col("geo", "VARCHAR"),
    _col("time", "INTEGER"),
    _col("value", "DOUBLE", True),
    _col("status", "VARCHAR", True),
]


def _jsonstat(values: object, status: object) -> bytes:
    return json.dumps(
        {
            "version": "2.0",
            "class": "dataset",
            "id": ["geo", "time"],
            "size": [2, 2],
            "dimension": {
                "geo": {"category": {"index": {"PT": 0, "ES": 1}}},
                "time": {"category": {"index": ["2024", "2025"]}},
            },
            "value": values,
            "status": status,
        }
    ).encode()


def test_jsonstat_sparse_values_and_status(tmp_path: Path) -> None:
    payload = _jsonstat({"0": 1.5, "1": 2.0, "3": 4.0}, {"1": "p", "2": ":"})
    rows = _run(tmp_path, "jsonstat", [payload], JSONSTAT_COLUMNS, ["geo", "time"], 4)
    assert rows == [
        ("ES", 2024, None, ":"),
        ("ES", 2025, 4.0, None),
        ("PT", 2024, 1.5, None),
        ("PT", 2025, 2.0, "p"),
    ]


def test_jsonstat_dense_values(tmp_path: Path) -> None:
    payload = _jsonstat([1.0, None, 3.0, 4.0], None)
    rows = _run(tmp_path, "jsonstat", [payload], JSONSTAT_COLUMNS, ["geo", "time"], 3)
    assert rows == [("ES", 2024, 3.0, None), ("ES", 2025, 4.0, None), ("PT", 2024, 1.0, None)]


def test_jsonstat_columns_must_follow_dimensions(tmp_path: Path) -> None:
    swapped = [JSONSTAT_COLUMNS[1], JSONSTAT_COLUMNS[0], *JSONSTAT_COLUMNS[2:]]
    with pytest.raises(CurationError):
        _run(tmp_path, "jsonstat", [_jsonstat({"0": 1.0}, None)], swapped, ["geo", "time"], 1)


WORLD_BANK_COLUMNS = [
    _col("indicator_id", "VARCHAR"),
    _col("indicator", "VARCHAR"),
    _col("country_id", "VARCHAR"),
    _col("country", "VARCHAR"),
    _col("countryiso3code", "VARCHAR"),
    _col("date", "INTEGER"),
    _col("value", "DOUBLE", True),
    _col("unit", "VARCHAR", True),
    _col("obs_status", "VARCHAR", True),
    _col("decimal", "INTEGER", True),
]


def _world_bank(code: str, records: list[tuple[str, float | None]], pages: int = 1) -> bytes:
    body = [
        {
            "indicator": {"id": code, "value": f"Indicator {code}"},
            "country": {"id": "PT", "value": "Portugal"},
            "countryiso3code": "PRT",
            "date": date,
            "value": value,
            "unit": "",
            "obs_status": "",
            "decimal": 0,
        }
        for date, value in records
    ]
    header = {
        "page": 1,
        "pages": pages,
        "per_page": 20000,
        "total": len(body),
        "lastupdated": "2026-11-11",
    }
    return json.dumps([header, body]).encode()


def test_world_bank_pages_are_flattened_and_appended(tmp_path: Path) -> None:
    payloads = [
        _world_bank("NY.GDP.MKTP.CN", [("2025", 3.0e11), ("2024", 2.9e11)]),
        _world_bank("SP.POP.TOTL", [("2025", None)]),
    ]
    rows = _run(
        tmp_path,
        "worldbank-json",
        payloads,
        WORLD_BANK_COLUMNS,
        ["indicator_id", "country_id", "date"],
        3,
    )
    assert rows[0][:7] == (
        "NY.GDP.MKTP.CN",
        "Indicator NY.GDP.MKTP.CN",
        "PT",
        "Portugal",
        "PRT",
        2024,
        2.9e11,
    )
    assert rows[0][7:] == (None, None, 0)
    assert rows[2][5:7] == (2025, None)


def test_world_bank_incomplete_response_is_refused(tmp_path: Path) -> None:
    payload = _world_bank("NY.GDP.MKTP.CN", [("2025", 1.0)], pages=2)
    with pytest.raises(CurationError):
        _run(
            tmp_path,
            "worldbank-json",
            [payload],
            WORLD_BANK_COLUMNS,
            ["indicator_id", "country_id", "date"],
            1,
        )


SDMX = (
    b"STRUCTURE,REF_AREA,Reference area,MEASURE,Measure,"
    b"TIME_PERIOD,Time period,OBS_VALUE,Observation value\n"
    b"DATAFLOW,PRT,Portugal,EMP,Employment rate,2024,,76.5,\n"
    b"DATAFLOW,PRT,Portugal,EMP,Employment rate,2025,,77.0,\n"
)

SDMX_COLUMNS = [
    _col("STRUCTURE", "VARCHAR"),
    _col("REF_AREA", "VARCHAR"),
    _col("MEASURE", "VARCHAR"),
    _col("TIME_PERIOD", "INTEGER"),
    _col("OBS_VALUE", "DOUBLE"),
]


def test_sdmx_csv_keeps_code_columns_and_drops_labels(tmp_path: Path) -> None:
    rows = _run(
        tmp_path, "sdmx-csv", [SDMX], SDMX_COLUMNS, ["REF_AREA", "MEASURE", "TIME_PERIOD"], 2
    )
    assert rows == [("DATAFLOW", "PRT", "EMP", 2024, 76.5), ("DATAFLOW", "PRT", "EMP", 2025, 77.0)]


def test_sdmx_csv_must_declare_every_code_column(tmp_path: Path) -> None:
    with pytest.raises(CurationError):
        _run(
            tmp_path,
            "sdmx-csv",
            [SDMX],
            SDMX_COLUMNS[1:],
            ["REF_AREA", "MEASURE", "TIME_PERIOD"],
            2,
        )


def _jsonstat_with_geo_index(index: object) -> bytes:
    doc = json.loads(_jsonstat({"0": 1.0}, None))
    doc["dimension"]["geo"]["category"]["index"] = index
    return json.dumps(doc).encode()


@pytest.mark.parametrize(
    "index",
    [{"PT": 0, "ES": 0}, {"PT": 0, "ES": 2}, {"PT": 1, "ES": 2}, {"PT": 0, "ES": True}],
)
def test_jsonstat_object_index_must_cover_every_position(tmp_path: Path, index: object) -> None:
    with pytest.raises(CurationError, match=r"0\.\.size-1"):
        _run(
            tmp_path,
            "jsonstat",
            [_jsonstat_with_geo_index(index)],
            JSONSTAT_COLUMNS,
            ["geo", "time"],
            1,
        )


@pytest.mark.parametrize("key", ["01", "+1", "-1", "1.0", " 1", "\u0661"])
def test_jsonstat_sparse_keys_must_be_canonical(tmp_path: Path, key: str) -> None:
    with pytest.raises(CurationError, match="canonical position"):
        _run(
            tmp_path,
            "jsonstat",
            [_jsonstat({"0": 1.0, key: 2.0}, None)],
            JSONSTAT_COLUMNS,
            ["geo", "time"],
            2,
        )


def test_jsonstat_repeated_keys_are_refused(tmp_path: Path) -> None:
    payload = _jsonstat({"0": 1.0}, None).replace(b'{"0": 1.0}', b'{"1": 1.0, "1": 2.0}')
    with pytest.raises(CurationError, match="repeats"):
        _run(tmp_path, "jsonstat", [payload], JSONSTAT_COLUMNS, ["geo", "time"], 1)


def test_jsonstat_dense_status_keeps_status_only_cells(tmp_path: Path) -> None:
    payload = _jsonstat({"0": 1.5}, [None, None, ":", "p"])
    rows = _run(tmp_path, "jsonstat", [payload], JSONSTAT_COLUMNS, ["geo", "time"], 3)
    assert rows == [("ES", 2024, None, ":"), ("ES", 2025, None, "p"), ("PT", 2024, 1.5, None)]


def test_jsonstat_status_array_must_match_the_cube(tmp_path: Path) -> None:
    with pytest.raises(CurationError, match="status array"):
        _run(
            tmp_path,
            "jsonstat",
            [_jsonstat({"0": 1.5}, [None, ":"])],
            JSONSTAT_COLUMNS,
            ["geo", "time"],
            1,
        )


def _world_bank_header(payload: bytes, **fields: object) -> bytes:
    header, body = json.loads(payload)
    header.update(fields)
    return json.dumps([header, body]).encode()


def test_world_bank_page_counts_may_be_decimal_text(tmp_path: Path) -> None:
    payload = _world_bank_header(
        _world_bank("NY.GDP.MKTP.CN", [("2025", 1.0)]), page="1", pages="1", total="1"
    )
    rows = _run(
        tmp_path,
        "worldbank-json",
        [payload],
        WORLD_BANK_COLUMNS,
        ["indicator_id", "country_id", "date"],
        1,
    )
    assert rows[0][5:7] == (2025, 1.0)


@pytest.mark.parametrize(
    "fields", [{"page": 2}, {"page": "2"}, {"pages": "01x"}, {"total": True}, {"page": None}]
)
def test_world_bank_page_must_be_one_of_one(tmp_path: Path, fields: dict[str, object]) -> None:
    payload = _world_bank_header(_world_bank("NY.GDP.MKTP.CN", [("2025", 1.0)]), **fields)
    with pytest.raises(CurationError):
        _run(
            tmp_path,
            "worldbank-json",
            [payload],
            WORLD_BANK_COLUMNS,
            ["indicator_id", "country_id", "date"],
            1,
        )


def _sdmx_counts(value: str) -> bytes:
    return b"STRUCTURE,Structure,TIME_PERIOD,OBS_VALUE\nDATAFLOW,,2024," + value.encode() + b"\n"


SDMX_COUNT_COLUMNS = [
    _col("STRUCTURE", "VARCHAR"),
    _col("TIME_PERIOD", "INTEGER"),
    _col("OBS_VALUE", "BIGINT"),
]


def test_integer_text_keeps_every_digit(tmp_path: Path) -> None:
    exact = 2**53 + 1  # not representable as a float
    rows = _run(
        tmp_path, "sdmx-csv", [_sdmx_counts(str(exact))], SDMX_COUNT_COLUMNS, ["TIME_PERIOD"], 1
    )
    assert rows == [("DATAFLOW", 2024, exact)]


@pytest.mark.parametrize("value", ["1.5", "2.0", "1e3", "nan", "0x10", "1_000"])
def test_integer_columns_refuse_non_integer_text(tmp_path: Path, value: str) -> None:
    with pytest.raises(CurationError, match="declared type"):
        _run(
            tmp_path,
            "sdmx-csv",
            [_sdmx_counts(value)],
            SDMX_COUNT_COLUMNS,
            ["TIME_PERIOD"],
            1,
        )


def test_double_columns_refuse_non_finite_text(tmp_path: Path) -> None:
    columns = [*SDMX_COUNT_COLUMNS[:2], _col("OBS_VALUE", "DOUBLE")]
    with pytest.raises(CurationError, match="declared type"):
        _run(tmp_path, "sdmx-csv", [_sdmx_counts("inf")], columns, ["TIME_PERIOD"], 1)


def test_double_columns_refuse_integers_beyond_float_range(tmp_path: Path) -> None:
    columns = [*JSONSTAT_COLUMNS[:2], _col("value", "DOUBLE", True), JSONSTAT_COLUMNS[3]]
    payload = _jsonstat({"0": 1.0}, None).replace(b'{"0": 1.0}', b'{"0": 1' + b"0" * 400 + b"}")
    with pytest.raises(CurationError, match="declared type"):
        _run(tmp_path, "jsonstat", [payload], columns, ["geo", "time"], 1)
