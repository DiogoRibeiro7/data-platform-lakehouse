"""Bounded reader for literal, rectangular XLSX worksheets (no formula evaluation)."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from io import BytesIO
from pathlib import Path
from zipfile import BadZipFile, ZipFile

_MAIN = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"
_PACKAGE_REL = "{http://schemas.openxmlformats.org/package/2006/relationships}"
_REF = re.compile(r"([A-Z]{1,3})([1-9][0-9]{0,6})")
_SHEET_PATH = re.compile(r"xl/worksheets/[^/\\]+\.xml")
_INDEX = re.compile(r"0|[1-9][0-9]{0,8}")
_NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_MAX_BYTES = 64 * 1024 * 1024
_MAX_ROWS = 1_048_576
_MAX_COLUMNS = 16_384
CellValue = str | bool | None


class XlsxError(ValueError):
    """The selected worksheet is outside the supported flat XLSX contract."""


def _xml_bytes(archive: ZipFile, name: str) -> bytes:
    info = archive.getinfo(name)
    if info.file_size > _MAX_BYTES:
        raise XlsxError("XLSX XML part exceeds 64 MiB.")
    raw = archive.read(info)
    # Only UTF-8 OOXML is supported; refuse DTDs/entities before XML parsing.
    raw.decode("utf-8-sig", errors="strict")
    if b"\x00" in raw or b"<!DOCTYPE" in raw or b"<!ENTITY" in raw:
        raise XlsxError("XLSX XML declarations or encoding are unsupported.")
    return raw


def _sheet_path(archive: ZipFile, sheet: str) -> str:
    workbook = ET.fromstring(_xml_bytes(archive, "xl/workbook.xml"))
    relationships = ET.fromstring(_xml_bytes(archive, "xl/_rels/workbook.xml.rels"))
    sheets = workbook.findall(f"{_MAIN}sheets/{_MAIN}sheet")
    matches = [item for item in sheets if item.get("name") == sheet]
    if len(matches) != 1 or matches[0].get("state", "visible") != "visible":
        raise XlsxError("XLSX recipe must select one visible worksheet by exact name.")
    relation = matches[0].get(f"{_REL}id")
    if not relation:
        raise XlsxError("Invalid XLSX worksheet relationship.")
    targets = [
        item
        for item in relationships.findall(f"{_PACKAGE_REL}Relationship")
        if item.get("Id") == relation
    ]
    if len(targets) != 1:
        raise XlsxError("Invalid XLSX worksheet relationship.")
    target = targets[0]
    if target.get("Type") != f"{_REL[1:-1]}/worksheet" or target.get("TargetMode") not in {
        None,
        "Internal",
    }:
        raise XlsxError("XLSX worksheet relationship must be internal.")
    member = target.get("Target", "")
    member = member[1:] if member.startswith("/") else f"xl/{member}"
    if _SHEET_PATH.fullmatch(member) is None:
        raise XlsxError("Invalid XLSX worksheet path.")
    return member


def _text(element: ET.Element) -> str:
    """Read plain or rich text without counting phonetic annotation text."""
    parts: list[str] = []
    for child in element:
        if child.tag == f"{_MAIN}t":
            parts.append(child.text or "")
        elif child.tag == f"{_MAIN}r":
            parts.extend(item.text or "" for item in child.findall(f"{_MAIN}t"))
    return "".join(parts)


def _shared_strings(archive: ZipFile) -> tuple[str, ...]:
    if "xl/sharedStrings.xml" not in archive.namelist():
        return ()
    root = ET.fromstring(_xml_bytes(archive, "xl/sharedStrings.xml"))
    if root.tag != f"{_MAIN}sst":
        raise XlsxError("Invalid XLSX shared string table.")
    return tuple(_text(item) for item in root.findall(f"{_MAIN}si"))


def _value(cell: ET.Element, strings: tuple[str, ...]) -> CellValue:
    if cell.find(f"{_MAIN}f") is not None:
        raise XlsxError("XLSX formulas are unsupported, including cached values.")
    kind = cell.get("t", "n")
    raw = cell.findtext(f"{_MAIN}v")
    if kind == "inlineStr":
        inline = cell.find(f"{_MAIN}is")
        return None if inline is None else _text(inline)
    if kind == "s":
        if raw is None or _INDEX.fullmatch(raw) is None or int(raw) >= len(strings):
            raise XlsxError("Invalid XLSX shared string index.")
        return strings[int(raw)]
    if kind == "n":
        if raw and _NUMBER.fullmatch(raw) is None:
            raise XlsxError("Invalid literal numeric XLSX cell.")
        return raw or None  # Preserve numeric lexemes for exact typed conversion.
    if kind == "b" and raw in {"0", "1"}:
        return raw == "1"
    raise XlsxError("Unsupported XLSX cell type (error, date or cached string).")


def _row(
    element: ET.Element, row_number: int, width: int, strings: tuple[str, ...]
) -> tuple[CellValue, ...]:
    values: list[CellValue] = [None] * width
    previous = 0
    for cell in element.findall(f"{_MAIN}c"):
        match = _REF.fullmatch(cell.get("r", ""))
        if match is None or int(match[2]) != row_number:
            raise XlsxError("Invalid XLSX cell coordinates.")
        index = 0
        for letter in match[1]:
            index = index * 26 + ord(letter) - ord("A") + 1
        if not previous < index <= _MAX_COLUMNS:
            raise XlsxError("Duplicate, unordered or out-of-range XLSX cells.")
        previous = index
        value = _value(cell, strings)
        if index <= width:
            values[index - 1] = value
        elif value not in (None, ""):
            raise XlsxError("XLSX data extend beyond the declared columns.")
    return tuple(values)


def flat_rows(path: Path, sheet: str, header: tuple[str, ...]) -> Iterator[tuple[CellValue, ...]]:
    """Yield literal rows of a named sheet, after checking the exact row-one header.

    Completely empty rows are omitted; blank cells within a data row are null. No
    formatting, calculation, date conversion, merged cells or external links are used.
    The path may be a SHA-named cache object without a filename extension.
    """
    if not 0 < len(header) <= _MAX_COLUMNS or path.stat().st_size > _MAX_BYTES:
        raise XlsxError("XLSX workbook or schema exceeds the reader's limits.")
    try:
        with ZipFile(path) as archive:
            names = archive.namelist()
            if len(names) != len(set(names)) or len(names) > 2048:
                raise XlsxError("Invalid or oversized XLSX ZIP directory.")
            member = _sheet_path(archive, sheet)
            strings = _shared_strings(archive)
            data = _xml_bytes(archive, member)
            previous = 0
            parent: ET.Element | None = None
            first = True
            for event, element in ET.iterparse(BytesIO(data), events=("start", "end")):
                if first:
                    if element.tag != f"{_MAIN}worksheet":
                        raise XlsxError("Expected an XLSX worksheet XML part.")
                    first = False
                if event == "start" and element.tag == f"{_MAIN}sheetData":
                    if parent is not None:
                        raise XlsxError("Repeated XLSX sheet data.")
                    parent = element
                if event != "end":
                    continue
                if element.tag == f"{_MAIN}mergeCell":
                    raise XlsxError("Merged cells are unsupported in a flat XLSX sheet.")
                if element.tag != f"{_MAIN}row":
                    continue
                raw = element.get("r", "")
                if not re.fullmatch(r"[1-9][0-9]{0,6}", raw):
                    raise XlsxError("Invalid XLSX row coordinates.")
                number = int(raw)
                if (
                    not previous < number <= _MAX_ROWS
                    or parent is None
                    or element not in parent
                ):
                    raise XlsxError("Duplicate, unordered or out-of-range XLSX rows.")
                values = _row(element, number, len(header), strings)
                parent.remove(element)
                if previous == 0:
                    if number != 1 or values != header:
                        raise XlsxError("XLSX header differs from the ordered recipe schema.")
                elif any(value not in (None, "") for value in values):
                    yield values
                previous = number
            if previous == 0:
                raise XlsxError("Empty XLSX worksheet.")
    except (BadZipFile, KeyError, ET.ParseError, UnicodeError, OSError, RuntimeError) as exc:
        raise XlsxError("Invalid or unreadable XLSX workbook.") from exc
