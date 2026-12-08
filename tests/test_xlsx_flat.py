"""Offline checks for flat XLSX curation and generic archive compatibility."""

from __future__ import annotations

import json
from io import BytesIO
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest
from test_generic_curation import _fixture

from data_platform_lakehouse.curation.generic import CurationError, curate, read_plan
from data_platform_lakehouse.curation.xlsx import XlsxError, flat_rows

_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_PACKAGE = "http://schemas.openxmlformats.org/package/2006/relationships"
_HEADER = (
    '<row r="1"><c r="A1" t="s"><v>0</v></c>'
    '<c r="B1" t="inlineStr"><is><t>value</t></is></c></row>'
)
_DATA = (
    '<row r="2"><c r="A2"><v>2020</v></c><c r="B2"><v>1.5</v></c></row>'
    '<row r="3"><c r="A3"><v>2021</v></c></row>'
    '<row r="4"><c r="B4"/></row>'
)


def workbook_bytes(
    rows: str = _HEADER + _DATA,
    *,
    target: str = "worksheets/sheet2.xml",
    target_mode: str = "",
    suffix: str = "",
    prefix: str = "",
) -> bytes:
    """Construct a minimal neutral workbook, with a different sheet before Data."""
    output = BytesIO()
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as archive:
        archive.writestr(
            "xl/workbook.xml",
            f'<workbook xmlns="{_MAIN}" xmlns:r="{_REL}"><sheets>'
            '<sheet name="Notes" sheetId="1" r:id="rId1"/>'
            '<sheet name="Data" sheetId="2" r:id="rId2"/>'
            "</sheets></workbook>",
        )
        archive.writestr(
            "xl/_rels/workbook.xml.rels",
            f'<Relationships xmlns="{_PACKAGE}">'
            f'<Relationship Id="rId1" Type="{_REL}/worksheet" Target="worksheets/sheet1.xml"/>'
            f'<Relationship Id="rId2" Type="{_REL}/worksheet" Target="{target}"'
            f"{target_mode}/></Relationships>",
        )
        archive.writestr(
            "xl/sharedStrings.xml",
            f'<sst xmlns="{_MAIN}"><si><r><t>ye</t></r><r><t>ar</t></r>'
            "<rPh><t>ignored</t></rPh></si></sst>",
        )
        archive.writestr(
            "xl/worksheets/sheet1.xml",
            f'<worksheet xmlns="{_MAIN}"><sheetData/></worksheet>',
        )
        archive.writestr(
            "xl/worksheets/sheet2.xml",
            f'{prefix}<worksheet xmlns="{_MAIN}"><sheetData>{rows}</sheetData>'
            f"{suffix}</worksheet>",
        )
    return output.getvalue()


def _read(tmp_path: Path, payload: bytes, sheet: str = "Data") -> list[tuple[object, ...]]:
    # RawResolver caches by SHA, not by an .xlsx filename.
    path = tmp_path / "cache-object"
    path.write_bytes(payload)
    return list(flat_rows(path, sheet, ("year", "value")))


def test_literal_rows_and_sparse_cells(tmp_path: Path) -> None:
    assert _read(tmp_path, workbook_bytes()) == [("2020", "1.5"), ("2021", None)]
    assert _read(tmp_path, workbook_bytes(target="/xl/worksheets/sheet2.xml")) == [
        ("2020", "1.5"),
        ("2021", None),
    ]


def test_boolean_is_not_a_number(tmp_path: Path) -> None:
    rows = _HEADER + '<row r="2"><c r="A2"><v>2020</v></c><c r="B2" t="b"><v>0</v></c></row>'
    assert _read(tmp_path, workbook_bytes(rows)) == [("2020", False)]


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        (b"not a workbook", "unreadable"),
        (workbook_bytes(_HEADER.replace("value", "wrong") + _DATA), "header"),
        (
            workbook_bytes(_HEADER + _DATA.replace("<v>1.5</v>", "<f>1+0.5</f><v>1.5</v>")),
            "formulas",
        ),
        (
            workbook_bytes(_HEADER + _DATA.replace('r="B2"', 'r="A2"')),
            "Duplicate",
        ),
        (
            workbook_bytes(_HEADER + _DATA.replace('r="B2"', 'r="C2"')),
            "beyond",
        ),
        (
            workbook_bytes(_HEADER + _DATA.replace('r="B2"', 'r="B3"')),
            "coordinates",
        ),
        (
            workbook_bytes(_HEADER + _DATA.replace("<v>1.5</v>", "<v>NaN</v>")),
            "numeric",
        ),
        (
            workbook_bytes(_HEADER + _DATA.replace('r="B2"', 'r="B2" t="e"')),
            "cell type",
        ),
        (workbook_bytes(_HEADER.replace("<v>0</v>", "<v>1</v>") + _DATA), "string index"),
        (workbook_bytes(target="../worksheets/sheet2.xml"), "path"),
        (workbook_bytes(target_mode=' TargetMode="External"'), "internal"),
        (workbook_bytes(suffix='<mergeCells><mergeCell ref="A2:B2"/></mergeCells>'), "Merged"),
        (workbook_bytes(prefix="<!DOCTYPE worksheet>"), "declarations"),
    ],
)
def test_refuse_ambiguous_or_malformed_workbooks(
    tmp_path: Path, payload: bytes, message: str
) -> None:
    with pytest.raises(XlsxError, match=message):
        _read(tmp_path, payload)


def test_exact_sheet_required(tmp_path: Path) -> None:
    with pytest.raises(XlsxError, match="exact name"):
        _read(tmp_path, workbook_bytes(), "data")


def test_plan_requires_sheet_and_disallows_date_formats(tmp_path: Path) -> None:
    inventory, _, recipe = _fixture(tmp_path, [workbook_bytes()], "xlsx-flat")
    with pytest.raises(CurationError):
        read_plan(recipe, inventory)
    model = json.loads(recipe.read_bytes())
    table = model["tables"][0]
    table["sheet"] = "Data"
    recipe.write_text(json.dumps(model), encoding="utf-8")
    assert read_plan(recipe, inventory).tables[0].sheet == "Data"
    table["columns"][1]["type"] = "DATE"
    recipe.write_text(json.dumps(model), encoding="utf-8")
    with pytest.raises(CurationError, match="date formats"):
        read_plan(recipe, inventory)
    table["format"] = "csv"
    recipe.write_text(json.dumps(model), encoding="utf-8")
    with pytest.raises(CurationError, match="table recipe fields"):
        read_plan(recipe, inventory)


def test_offline_curation_and_archive(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    from data_platform_connectors.object_storage.local import LocalBlobStore
    from test_generic_archive import _batch, _prepared

    from data_platform_lakehouse.archive.catalogue import DataCatalog, publish_catalogue

    args = _batch(tmp_path, workbook_bytes(), kind="xlsx-flat", sheet="Data")
    manifest, candidates = _prepared(args)
    store = LocalBlobStore(tmp_path / "archive")
    first = publish_catalogue(store, manifest, candidates)
    second = publish_catalogue(store, manifest, candidates)
    assert first["files_published"] == 1
    assert second["files_reused"] == 1
    catalog = DataCatalog(tmp_path / "reader-cache", store=store)
    (entry,) = catalog.search("example.observations")
    assert entry.rows == 2
    path = catalog.load(entry.pin(("year", "value"))).path
    with duckdb.connect(":memory:") as connection:
        assert connection.execute(
            "SELECT * FROM read_parquet(?) ORDER BY year", [str(path)]
        ).fetchall() == [(2020, 1.5), (2021, None)]


def test_invalid_workbook_leaves_no_manifest(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    bad = workbook_bytes(_HEADER + _DATA.replace("<v>2021</v>", "<v>2020</v>"))
    inventory, resolver, recipe = _fixture(tmp_path, [bad], "xlsx-flat")
    model = json.loads(recipe.read_bytes())
    model["tables"][0]["sheet"] = "Data"
    recipe.write_text(json.dumps(model), encoding="utf-8")
    output = tmp_path / "silver"
    with pytest.raises(CurationError, match="Duplicate natural grain"):
        curate(read_plan(recipe, inventory), resolver, output)
    assert not list(output.glob("manifests/*"))
    assert not list(output.glob("parquet/*"))
