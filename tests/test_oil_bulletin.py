"""Offline checks for the Weekly Oil Bulletin adapters and their archive round trip."""

from __future__ import annotations

import json
from io import BytesIO
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest
from test_generic_curation import _fixture

from data_platform_lakehouse.curation.generic import CurationError, read_plan
from data_platform_lakehouse.curation.oil_bulletin import (
    RATE_PRODUCTS,
    OilBulletinError,
    price_rows,
    rate_rows,
)

_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_PACKAGE = "http://schemas.openxmlformats.org/package/2006/relationships"


def _text(ref: str, value: str) -> str:
    return f'<c r="{ref}" t="inlineStr"><is><t xml:space="preserve">{value}</t></is></c>'


def _num(ref: str, value: str) -> str:
    return f'<c r="{ref}"><v>{value}</v></c>'


def _row(number: int, *cells: str) -> str:
    return f'<row r="{number}">{"".join(cells)}</row>'


def workbook(sheet: str, rows: str, *, merges: str = "", properties: str = "") -> bytes:
    """A workbook with one other sheet before the named one."""
    output = BytesIO()
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as archive:
        archive.writestr(
            "xl/workbook.xml",
            f'<workbook xmlns="{_MAIN}" xmlns:r="{_REL}">{properties}<sheets>'
            '<sheet name="Consumption" sheetId="1" r:id="rId1"/>'
            f'<sheet name="{sheet}" sheetId="2" r:id="rId2"/>'
            "</sheets></workbook>",
        )
        archive.writestr(
            "xl/_rels/workbook.xml.rels",
            f'<Relationships xmlns="{_PACKAGE}">'
            f'<Relationship Id="rId1" Type="{_REL}/worksheet" Target="worksheets/sheet1.xml"/>'
            f'<Relationship Id="rId2" Type="{_REL}/worksheet" Target="worksheets/sheet2.xml"/>'
            "</Relationships>",
        )
        archive.writestr(
            "xl/worksheets/sheet1.xml",
            f'<worksheet xmlns="{_MAIN}"><sheetData/></worksheet>',
        )
        archive.writestr(
            "xl/worksheets/sheet2.xml",
            f'<worksheet xmlns="{_MAIN}"><sheetData>{rows}</sheetData>{merges}</worksheet>',
        )
    return output.getvalue()


_PRICE_HEADER = (
    _row(
        1,
        _text("A1", "Consumer prices of petroleum products"),
        _text("B1", "CTR"),
        _text("C1", "AT_price_with_tax_euro95"),
        _text("D1", "AT_price_with_tax_LPG"),
        _text("E1", "CTR"),
        _text("F1", "BG_exchange_rate"),
        _text("G1", "BG_price_with_tax_euro95"),
    )
    + _row(2, _text("C2", "Euro-super 95  (I)"))
    + _row(3, _text("A3", "Date"), _text("C3", "1000 l"))
)
_PRICE_DATA = (
    _row(
        4,
        _num("A4", "46356"),
        _text("B4", "AT_"),
        _num("C4", "1745.5"),
        _num("D4", "954"),
        _text("E4", "BG_"),
        _num("F4", "1.95583"),
        _num("G4", "1500"),
    )
    + _row(5, _num("A5", "46349"), _text("B5", "AT_"), _num("C5", "1700"))
    + _row(6)
    + _row(7, _text("A7", "Notes:"))
    + _row(8, _text("B8", "EUR"), _num("J8", "2014"))
)


def _prices(tmp_path: Path, payload: bytes, sheet: str = "Prices with taxes") -> list[object]:
    path = tmp_path / "cache-object"  # cached by SHA, with no .xlsx name
    path.write_bytes(payload)
    return list(price_rows(path, sheet))


def test_price_sheet_becomes_one_row_per_week_and_code(tmp_path: Path) -> None:
    rows = _prices(tmp_path, workbook("Prices with taxes", _PRICE_HEADER + _PRICE_DATA))
    assert rows == [
        ("2026-11-30", "AT", "price_with_tax_euro95", "1745.5"),
        ("2026-11-30", "AT", "price_with_tax_LPG", "954"),
        ("2026-11-30", "BG", "exchange_rate", "1.95583"),
        ("2026-11-30", "BG", "price_with_tax_euro95", "1500"),
        ("2026-11-23", "AT", "price_with_tax_euro95", "1700"),
        ("2026-11-23", "AT", "price_with_tax_LPG", None),
        ("2026-11-23", "BG", "exchange_rate", None),
        ("2026-11-23", "BG", "price_with_tax_euro95", None),
    ]


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        (_PRICE_HEADER.replace("AT_price_with_tax_LPG", "Total"), "Unexpected price header"),
        (_PRICE_HEADER.replace("AT_price_with_tax_LPG", "BE_price_with_tax_LPG"), "mixes"),
        (_PRICE_HEADER.replace("BG_exchange_rate", "AT_exchange_rate"), "two blocks"),
        (_PRICE_HEADER.replace(">Date<", ">Week<"), "Date"),
        (_PRICE_HEADER.replace('r="E1"', 'r="H1"'), "contiguous|Duplicate"),
    ],
)
def test_refuse_unexpected_price_headers(tmp_path: Path, rows: str, message: str) -> None:
    with pytest.raises(OilBulletinError, match=message):
        _prices(tmp_path, workbook("Prices with taxes", rows + _PRICE_DATA))


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (_PRICE_DATA.replace(_num("C4", "1745.5"), _text("C4", "1745.5")), "numeric"),
        (_PRICE_DATA.replace("<v>1745.5</v>", "<f>1+1</f><v>2</v>"), "formulas"),
        (_PRICE_DATA.replace(_text("B5", "AT_"), _text("B5", "BE_")), "marker differs"),
        (_PRICE_DATA.replace(_text("B5", "AT_"), ""), "without its country marker"),
        (_PRICE_DATA.replace("46349", "46356"), "Repeated date"),
        (_PRICE_DATA.replace("46349", "46349.5"), "whole-day"),
        (_PRICE_DATA + _row(9, _num("A9", "46342")), "follows the notes"),
        (_PRICE_DATA.replace(_num("G4", "1500"), _num("H4", "1500")), "beyond"),
    ],
)
def test_refuse_unexpected_price_cells(tmp_path: Path, data: str, message: str) -> None:
    with pytest.raises(OilBulletinError, match=message):
        _prices(tmp_path, workbook("Prices with taxes", _PRICE_HEADER + data))


def test_price_sheet_refuses_other_sheets_merges_and_1904_dates(tmp_path: Path) -> None:
    rows = _PRICE_HEADER + _PRICE_DATA
    with pytest.raises(OilBulletinError, match="price sheet"):
        _prices(tmp_path, workbook("Consumption", rows), "Consumption")
    merged = workbook(
        "Prices with taxes", rows, merges='<mergeCells><mergeCell ref="A1:B1"/></mergeCells>'
    )
    with pytest.raises(OilBulletinError, match="Merged"):
        _prices(tmp_path, merged)
    old = workbook("Prices with taxes", rows, properties='<workbookPr date1904="1"/>')
    with pytest.raises(OilBulletinError, match="1904"):
        _prices(tmp_path, old)


_LABELS = [
    _text(f"{column}3", label.replace("(I)", " (I) ") if column == "C" else label)
    for column, (label, _) in zip("CDEFGH", RATE_PRODUCTS, strict=True)
]
_RATE_ROWS = (
    _row(1, _text("C1", "VAT (Value added tax), %"))
    + _row(2, _text("A2", "CTR"))
    + _row(3, _text("B3", "Since:"), *_LABELS)
    + _row(4, *(_text(f"{column}4", "1000 l") for column in "CDEFGH"))
    + _row(
        5,
        _text("A5", "AT_"),
        _num("B5", "34700"),
        _num("C5", "20"),
        _num("D5", "20"),
        _num("E5", "20"),
        _num("F5", "20"),
    )
    + _row(6, _text("A6", "IT_"), _num("C6", "22"), _num("H6", "22"))
    + _row(8, _text("B8", "Disclaimer"))
)
_TITLE_MERGE = '<mergeCells count="1"><mergeCell ref="C1:H1"/></mergeCells>'


def _rates(tmp_path: Path, rows: str = _RATE_ROWS, merges: str = _TITLE_MERGE) -> list[object]:
    path = tmp_path / "cache-object"
    path.write_bytes(workbook("VAT", rows, merges=merges))
    return list(rate_rows(path, "VAT"))


def test_rates_sheet_rows(tmp_path: Path) -> None:
    rows = _rates(tmp_path)
    assert rows[:4] == [
        ("vat", "AT", "1995-01-01", "euro95", "20"),
        ("vat", "AT", "1995-01-01", "diesel", "20"),
        ("vat", "AT", "1995-01-01", "heating_oil", "20"),
        ("vat", "AT", "1995-01-01", "fuel_oil_1", "20"),
    ]
    assert rows[6:] == [
        ("vat", "IT", None, "euro95", "22"),
        ("vat", "IT", None, "diesel", None),
        ("vat", "IT", None, "heating_oil", None),
        ("vat", "IT", None, "fuel_oil_1", None),
        ("vat", "IT", None, "fuel_oil_2", None),
        ("vat", "IT", None, "LPG", "22"),
    ]


@pytest.mark.parametrize(
    ("rows", "merges", "message"),
    [
        (_RATE_ROWS.replace("Euro-super 95", "Euro-super 98"), _TITLE_MERGE, "product labels"),
        (_RATE_ROWS, '<mergeCells><mergeCell ref="A5:B5"/></mergeCells>', "title rows"),
        (_RATE_ROWS.replace(">IT_<", ">AT_<"), _TITLE_MERGE, "Invalid rates row"),
        (_RATE_ROWS.replace(_num("C6", "22"), _text("C6", "22")), _TITLE_MERGE, "numeric"),
        (_RATE_ROWS + _row(9, _text("A9", "SK_")), _TITLE_MERGE, "follows the notes"),
        (_RATE_ROWS.replace(">CTR<", ">Country<"), _TITLE_MERGE, "CTR"),
    ],
)
def test_refuse_unexpected_rates_sheets(
    tmp_path: Path, rows: str, merges: str, message: str
) -> None:
    with pytest.raises(OilBulletinError, match=message):
        _rates(tmp_path, rows, merges)


_PRICE_TABLE = {
    "columns": [
        {"name": "date", "type": "DATE", "nullable": False},
        {"name": "geo", "type": "VARCHAR", "nullable": False},
        {"name": "series", "type": "VARCHAR", "nullable": False},
        {"name": "value", "type": "DOUBLE", "nullable": True},
    ],
    "grain": ["date", "geo", "series"],
    "expected_rows": 8,
}


def test_plan_checks_sheet_and_fixed_schema(tmp_path: Path) -> None:
    payload = workbook("Prices with taxes", _PRICE_HEADER + _PRICE_DATA)
    inventory, _, recipe = _fixture(tmp_path, [payload], "ec-oil-bulletin-prices")
    model = json.loads(recipe.read_bytes())
    model["tables"][0].update(_PRICE_TABLE, sheet="Consumption")
    recipe.write_text(json.dumps(model), encoding="utf-8")
    with pytest.raises(CurationError, match="not one this adapter reads"):
        read_plan(recipe, inventory)
    model["tables"][0]["sheet"] = "Prices wo taxes"
    recipe.write_text(json.dumps(model), encoding="utf-8")
    assert read_plan(recipe, inventory).tables[0].sheet == "Prices wo taxes"


def test_offline_curation_and_archive(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    from data_platform_connectors.object_storage.local import LocalBlobStore
    from test_generic_archive import _batch, _prepared

    from data_platform_lakehouse.archive.catalogue import DataCatalog, publish_catalogue

    args = _batch(
        tmp_path,
        workbook("Prices with taxes", _PRICE_HEADER + _PRICE_DATA),
        kind="ec-oil-bulletin-prices",
        sheet="Prices with taxes",
        table=_PRICE_TABLE,
    )
    store = LocalBlobStore(tmp_path / "archive")
    publish_catalogue(store, *_prepared(args))
    catalog = DataCatalog(tmp_path / "reader-cache", store=store)
    (entry,) = catalog.search("example.observations")
    assert entry.rows == 8
    path = catalog.load(entry.pin(("date", "geo", "series", "value"))).path
    with duckdb.connect(":memory:") as connection:
        rows = connection.execute(
            "SELECT CAST(date AS VARCHAR), geo, series, value FROM read_parquet(?) "
            "WHERE geo = 'AT' ORDER BY date, series",
            [str(path)],
        ).fetchall()
    assert rows == [
        ("2026-11-23", "AT", "price_with_tax_LPG", None),
        ("2026-11-23", "AT", "price_with_tax_euro95", 1700.0),
        ("2026-11-30", "AT", "price_with_tax_LPG", 954.0),
        ("2026-11-30", "AT", "price_with_tax_euro95", 1745.5),
    ]


def test_wrong_columns_are_refused_at_curation(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    from test_generic_archive import _batch

    table = dict(_PRICE_TABLE, columns=list(reversed(_PRICE_TABLE["columns"])))  # type: ignore[call-overload]
    with pytest.raises(CurationError, match="fixed schema"):
        _batch(
            tmp_path,
            workbook("Prices with taxes", _PRICE_HEADER + _PRICE_DATA),
            kind="ec-oil-bulletin-prices",
            sheet="Prices with taxes",
            table=table,
        )
