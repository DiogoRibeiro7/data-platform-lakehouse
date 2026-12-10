"""Reviewed adapters for the European Commission's Weekly Oil Bulletin workbooks.

Two layouts are read, each by its fixed rules and nothing else:

* ``ec-oil-bulletin-prices``: a weekly history sheet of
  ``Weekly_Oil_Bulletin_Prices_History_maticni_4web.xlsx`` ("Prices with taxes",
  "Prices wo taxes"). Row 1 holds the title and, per country, a ``CTR`` column followed by
  that country's codes (``AT_price_with_tax_euro95``, ``BG_exchange_rate``); row 3 starts with
  ``Date``; each later row starts with an Excel date serial, until the first row whose first
  cell is not a number, where the notes begin (no dated row may follow them). Every code
  column becomes rows of (date, geo, series, value), one per reporting week, with null where
  the cell is empty.
* ``ec-oil-bulletin-rates``: a sheet of ``Oil_Bulletin_Duties_and_taxes.xlsx`` ("VAT",
  "Excise duties", "Other Indirect Taxes"). Row 2 is ``CTR``; row 3 is ``Since:`` and the six
  product labels, checked exactly; each later row starts with a country code (``AT_``), its
  date in force and one rate per product. Rows are (tax, geo, since, product, value).

Cells are read literally through ``xlsx.sheet_cells``: no formulas, no formatting, no merged
cells outside the title row of the rates sheets, and dates only in the 1900 system.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

from data_platform_lakehouse.curation.xlsx import Literal, XlsxError, excel_date, sheet_cells

PRICE_COLUMNS = ("date", "geo", "series", "value")
RATE_COLUMNS = ("tax", "geo", "since", "product", "value")
PRICE_SHEETS = frozenset({"Prices with taxes", "Prices wo taxes"})
RATE_SHEETS = {"VAT": "vat", "Excise duties": "excise", "Other Indirect Taxes": "other_indirect"}
# The six product columns C..H of the rates sheets: their labels, whitespace collapsed, and the
# product codes that the price history gives the same labels.
RATE_PRODUCTS = (
    ("Euro-super 95 (I)", "euro95"),
    ("Gas oil automobile Automotive gas oil Dieselkraftstoff (I)", "diesel"),
    ("Gas oil de chauffage Heating gas oil Heizöl (II)", "heating_oil"),
    ("Fuel oil - Schweres Heizöl (III) Soufre", "fuel_oil_1"),
    ("Fuel oil -Schweres Heizöl (III) Soufre > 1% Sulphur > 1% Schwefel > 1%", "fuel_oil_2"),
    ("GPL pour moteur LPG motor fuel", "LPG"),
)
_CODE = re.compile(r"([A-Z]{2,3})_([a-z][A-Za-z0-9]*(?:_[A-Za-z0-9]+)*)")
_RATE_COUNTRY = re.compile(r"([A-Z]{2})_")
_MAX_WIDTH = 4096


class OilBulletinError(ValueError):
    """The workbook is outside the reviewed Weekly Oil Bulletin layout."""


def _text(literal: Literal | None) -> str | None:
    if literal is None or literal[0] != "text" or not isinstance(literal[1], str):
        return None
    return literal[1]


def _number(literal: Literal | None) -> str | None:
    """The lexeme of a numeric cell, or None for an empty one; text and Booleans are refused."""
    if literal is None:
        return None
    kind, value = literal
    if kind != "number" or not isinstance(value, str):
        raise OilBulletinError("Expected a numeric or empty Oil Bulletin value cell.")
    return value


def _blocks(header: dict[int, Literal]) -> list[tuple[int, str, list[tuple[int, str]]]]:
    """(CTR column, geo, [(column, series)]) for each country block of the price header."""
    if not (_text(header.get(1)) or "").strip():
        raise OilBulletinError("Expected the bulletin title in A1.")
    columns = sorted(index for index in header if index > 1)
    if not columns or columns != list(range(2, columns[-1] + 1)):
        raise OilBulletinError("The price header must be contiguous from column B.")
    if columns[-1] > _MAX_WIDTH:
        raise OilBulletinError("The price header is too wide.")
    blocks: list[tuple[int, str, list[tuple[int, str]]]] = []
    geos: set[str] = set()
    labels: set[str] = set()
    for index in columns:
        label = _text(header[index])
        if label == "CTR":
            blocks.append((index, "", []))
            continue
        match = _CODE.fullmatch(label or "")
        if match is None or not blocks:
            raise OilBulletinError(f"Unexpected price header cell {label!r}.")
        ctr, geo, codes = blocks[-1]
        if not geo:
            if match[1] in geos:
                raise OilBulletinError("A country appears in two blocks.")
            geos.add(match[1])
            geo = match[1]
            blocks[-1] = (ctr, geo, codes)
        if match[1] != geo or match[0] in labels:
            raise OilBulletinError("A country block mixes country codes or repeats a code.")
        labels.add(match[0])
        codes.append((index, match[2]))
    if any(not codes for _, _, codes in blocks):
        raise OilBulletinError("A country block has no codes.")
    return blocks


def price_rows(path: Path, sheet: str) -> Iterator[tuple[str, str, str, str | None]]:
    """(date, geo, series, value) for every code column and reporting week of a price sheet."""
    if sheet not in PRICE_SHEETS:
        raise OilBulletinError("Not a reviewed Oil Bulletin price sheet.")
    try:
        rows = sheet_cells(path, sheet)
        number, header = next(rows, (0, {}))
        if number != 1:
            raise OilBulletinError("Expected the price header in row 1.")
        blocks = _blocks(header)
        last = max(index for _, _, codes in blocks for index, _ in codes)
        started = ended = False
        dates: set[str] = set()
        for number, cells in rows:
            if not started:
                if number == 2:
                    continue  # product labels
                if number != 3 or _text(cells.get(1)) != "Date":
                    raise OilBulletinError("Expected 'Date' in A3.")
                started = True
                continue
            dated = cells.get(1, ("", ""))[0] == "number"
            if ended:
                if dated:
                    raise OilBulletinError("A dated row follows the notes.")
                continue
            if not dated:
                ended = True
                continue
            day = excel_date(cells[1])
            if day in dates or max(cells) > last:
                raise OilBulletinError("Repeated date, or values beyond the price header.")
            dates.add(day)
            for ctr, geo, codes in blocks:
                values = [_number(cells.get(index)) for index, _ in codes]
                marker = cells.get(ctr)
                if marker is None:
                    if any(value is not None for value in values):
                        raise OilBulletinError("Values in a block without its country marker.")
                elif _text(marker) != f"{geo}_":
                    raise OilBulletinError("A country marker differs from its block.")
                for (_, series), value in zip(codes, values, strict=True):
                    yield day, geo, series, value
        if not dates:
            raise OilBulletinError("No dated rows in the price sheet.")
    except XlsxError as exc:
        raise OilBulletinError(str(exc)) from exc


def rate_rows(path: Path, sheet: str) -> Iterator[tuple[str, str, str | None, str, str | None]]:
    """(tax, geo, since, product, value) for every country and product of a rates sheet."""
    tax = RATE_SHEETS.get(sheet)
    if tax is None:
        raise OilBulletinError("Not a reviewed Oil Bulletin rates sheet.")
    labels = tuple(label for label, _ in RATE_PRODUCTS)
    try:
        stage = 0  # 0 title, 1 CTR, 2 labels, 3 units, 4 countries, 5 notes
        countries: set[str] = set()
        for number, cells in sheet_cells(path, sheet, merged_until=1):
            if stage == 0 and number == 1:
                stage = 1
                continue
            if stage <= 1:
                if number != 2 or set(cells) != {1} or _text(cells[1]) != "CTR":
                    raise OilBulletinError("Expected 'CTR' alone in row 2.")
                stage = 2
            elif stage == 2:
                found = tuple(" ".join((_text(cells.get(i)) or "").split()) for i in range(3, 9))
                if number != 3 or _text(cells.get(2)) != "Since:" or found != labels:
                    raise OilBulletinError("Row 3 differs from the reviewed product labels.")
                if set(cells) - set(range(2, 9)):
                    raise OilBulletinError("Row 3 has cells outside B:H.")
                stage = 3
            elif stage == 3:
                if number != 4 or set(cells) - set(range(3, 9)):
                    raise OilBulletinError("Expected only the units, in C4:H4.")
                stage = 4
            elif stage == 5 or 1 not in cells:
                if _RATE_COUNTRY.fullmatch(_text(cells.get(1)) or ""):
                    raise OilBulletinError("A country row follows the notes.")
                stage = 5
            else:
                match = _RATE_COUNTRY.fullmatch(_text(cells[1]) or "")
                if match is None or match[1] in countries or max(cells) > 8:
                    raise OilBulletinError("Invalid rates row.")
                countries.add(match[1])
                since = excel_date(cells[2]) if 2 in cells else None
                for offset, (_, product) in enumerate(RATE_PRODUCTS):
                    yield tax, match[1], since, product, _number(cells.get(3 + offset))
        if not countries:
            raise OilBulletinError("No country rows in the rates sheet.")
    except XlsxError as exc:
        raise OilBulletinError(str(exc)) from exc
