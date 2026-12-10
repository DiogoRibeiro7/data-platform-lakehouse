"""Offline checks for the AMECO bulk-download adapter and its archive round trip."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from data_platform_lakehouse.curation.ameco import AmecoError, ameco_rows
from data_platform_lakehouse.curation.generic import CurationError

_HEADER = b"CODE;COUNTRY;SUB-CHAPTER;TITLE;UNIT;2020;2021;2022;\r\n"
_FIRST = (
    _HEADER
    + b"HUN.1.0.0.0.HWCDW;Hungary;04 Pay;Compensation ;1000 HUF;1.5;NA;2.5   \r\n"
    + b"ROM.1.0.0.0.HWCDW;Romania;04 Pay;Compensation ;1000 RON;NA;NA;NA          \r\n"
)
_SECOND = (
    _HEADER
    + b"TUR.1.0.0.0.UVGD;T\xfcrkiye;01 GDP;Gross domestic product ;Mrd;1;-2.25;3e2\r\n"
    + b"HUN.1.0.0.0.HWCDW;Hungary;99 Other;Compensation ;1000 HUF;1.5;NA;2.5\r\n"
)


def archive(members: dict[str, bytes]) -> bytes:
    output = BytesIO()
    with ZipFile(output, "w", compression=ZIP_DEFLATED) as zipped:
        for name, payload in members.items():
            zipped.writestr(name, payload)
    return output.getvalue()


def _read(tmp_path: Path, payload: bytes) -> list[tuple[object, ...]]:
    path = tmp_path / "cache-object"
    path.write_bytes(payload)
    return list(ameco_rows(path))


def test_one_row_per_value_in_chapter_order(tmp_path: Path) -> None:
    # Members are read in chapter order (2 before 10), not in archive or name order.
    rows = _read(tmp_path, archive({"AMECO10.TXT": _SECOND, "AMECO2.TXT": _FIRST}))
    assert rows == [
        ("HUN", "1.0.0.0.HWCDW", "Hungary", "04 Pay", "Compensation ", "1000 HUF", 2020, "1.5"),
        ("HUN", "1.0.0.0.HWCDW", "Hungary", "04 Pay", "Compensation ", "1000 HUF", 2022, "2.5"),
        ("TUR", "1.0.0.0.UVGD", "Türkiye", "01 GDP", "Gross domestic product ", "Mrd", 2020, "1"),
        (
            "TUR",
            "1.0.0.0.UVGD",
            "Türkiye",
            "01 GDP",
            "Gross domestic product ",
            "Mrd",
            2021,
            "-2.25",
        ),
        ("TUR", "1.0.0.0.UVGD", "Türkiye", "01 GDP", "Gross domestic product ", "Mrd", 2022, "3e2"),
        ("HUN", "1.0.0.0.HWCDW", "Hungary", "99 Other", "Compensation ", "1000 HUF", 2020, "1.5"),
        ("HUN", "1.0.0.0.HWCDW", "Hungary", "99 Other", "Compensation ", "1000 HUF", 2022, "2.5"),
    ]


@pytest.mark.parametrize(
    ("members", "message"),
    [
        ({"AMECO1.TXT": _FIRST, "README.TXT": b""}, "Unexpected"),
        ({"AMECO1.TXT": _FIRST.replace(b"2021", b"2023")}, "consecutive"),
        ({"AMECO1.TXT": _FIRST.replace(b"CODE;COUNTRY", b"CODE;NAME")}, "header"),
        ({"AMECO1.TXT": _FIRST.replace(b";2.5   ", b";2.5;7")}, "width"),
        ({"AMECO1.TXT": _FIRST.replace(b";1.5;", b";n/a;")}, "neither"),
        ({"AMECO1.TXT": _FIRST.replace(b";1.5;", b"; 1.5;")}, "neither"),
        ({"AMECO1.TXT": _FIRST.replace(b"HUN.1.0.0.0", b"HUN-1.0.0.0")}, "series code"),
        ({"AMECO1.TXT": _FIRST.replace(b"Hungary", b"Hun\x07gary")}, "control"),
        ({"AMECO1.TXT": _FIRST.replace(b"Hungary", b"Hun\x81gary")}, "unreadable"),
        ({"AMECO1.TXT": _FIRST, "AMECO01.TXT": _FIRST}, "Unexpected|repeats"),
    ],
)
def test_refuse_unexpected_archives(
    tmp_path: Path, members: dict[str, bytes], message: str
) -> None:
    with pytest.raises(AmecoError, match=message):
        _read(tmp_path, archive(members))


def test_refuse_files_that_are_not_archives(tmp_path: Path) -> None:
    with pytest.raises(AmecoError, match="unreadable"):
        _read(tmp_path, b"CODE;COUNTRY")


_TABLE = {
    "columns": [
        {"name": name, "type": "VARCHAR", "nullable": False}
        for name in ("geo", "variable", "country", "sub_chapter", "title", "unit")
    ]
    + [
        {"name": "year", "type": "INTEGER", "nullable": False},
        {"name": "value", "type": "DOUBLE", "nullable": False},
    ],
    "grain": ["geo", "variable", "sub_chapter", "year"],
    "expected_rows": 7,
}


def test_offline_curation_and_archive(tmp_path: Path) -> None:
    duckdb = pytest.importorskip("duckdb")
    from data_platform_connectors.object_storage.local import LocalBlobStore
    from test_generic_archive import _batch, _prepared

    from data_platform_lakehouse.archive.catalogue import DataCatalog, publish_catalogue

    payload = archive({"AMECO1.TXT": _FIRST, "AMECO2.TXT": _SECOND})
    args = _batch(tmp_path, payload, kind="ameco-zip", table=_TABLE)
    store = LocalBlobStore(tmp_path / "archive")
    publish_catalogue(store, *_prepared(args))
    catalog = DataCatalog(tmp_path / "reader-cache", store=store)
    (entry,) = catalog.search("example.observations")
    assert entry.rows == 7
    path = catalog.load(entry.pin(("geo", "sub_chapter", "year", "value"))).path
    with duckdb.connect(":memory:") as connection:
        assert connection.execute(
            "SELECT geo, sub_chapter, year, value FROM read_parquet(?) "
            "WHERE geo <> 'TUR' ORDER BY sub_chapter, year",
            [str(path)],
        ).fetchall() == [
            ("HUN", "04 Pay", 2020, 1.5),
            ("HUN", "04 Pay", 2022, 2.5),
            ("HUN", "99 Other", 2020, 1.5),
            ("HUN", "99 Other", 2022, 2.5),
        ]


def test_a_series_repeated_in_one_sub_chapter_fails_the_grain(tmp_path: Path) -> None:
    pytest.importorskip("duckdb")
    from test_generic_archive import _batch

    repeated = _SECOND.replace(b"99 Other", b"04 Pay")
    with pytest.raises(CurationError, match="Duplicate natural grain"):
        _batch(
            tmp_path,
            archive({"AMECO1.TXT": _FIRST, "AMECO2.TXT": repeated}),
            kind="ameco-zip",
            table=_TABLE,
        )
