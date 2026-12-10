"""Reviewed adapter for the AMECO bulk download of the European Commission (``ameco0.zip``).

The archive holds one semicolon-separated text file per chapter (``AMECO1.TXT`` to
``AMECO18.TXT``) in Windows-1252. Each starts with the header
``CODE;COUNTRY;SUB-CHAPTER;TITLE;UNIT;<year>;...;<year>`` (consecutive years, an optional
trailing empty field), and each line holds one series: its code ``<geo>.<variable>``
(``HUN.1.0.0.0.HWCDW``), country name, sub-chapter, title, unit and one value per year, ``NA``
where there is none. Values may carry trailing spaces, which are removed; anything that is
neither a decimal number nor ``NA`` is refused.

A series can appear in two chapters (general government saving is listed under "Gross saving"
and under "Revenue"), so a row is identified by its geo, variable, sub-chapter and year. One row
is written per year with a value; texts are kept exactly as published, trailing spaces included.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path
from zipfile import BadZipFile, ZipFile, ZipInfo

AMECO_COLUMNS = ("geo", "variable", "country", "sub_chapter", "title", "unit", "year", "value")
_MEMBER = re.compile(r"AMECO([1-9][0-9]?)\.TXT")
_CODE = re.compile(r"([A-Z][A-Z0-9_]{0,7})\.([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+\.[A-Z0-9_]+)")
_YEAR = re.compile(r"(?:1[89]|2[0-9])[0-9]{2}")
_NUMBER = re.compile(r"-?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
_HEAD = ["CODE", "COUNTRY", "SUB-CHAPTER", "TITLE", "UNIT"]
_MAX_ARCHIVE = 64 * 1024 * 1024
_MAX_MEMBER = 32 * 1024 * 1024
_MAX_TOTAL = 256 * 1024 * 1024
_MAX_MEMBERS = 64


class AmecoError(ValueError):
    """The archive is outside the reviewed AMECO bulk-download layout."""


def _members(archive: ZipFile) -> list[tuple[int, ZipInfo]]:
    infos = archive.infolist()
    names = [info.filename for info in infos]
    if not infos or len(infos) > _MAX_MEMBERS or len(names) != len(set(names)):
        raise AmecoError("Invalid AMECO archive directory.")
    members: list[tuple[int, ZipInfo]] = []
    total = 0
    for info in infos:
        match = _MEMBER.fullmatch(info.filename)
        if match is None or info.is_dir() or info.flag_bits & 0x1:
            raise AmecoError("Unexpected or encrypted AMECO archive member.")
        if info.file_size > _MAX_MEMBER:
            raise AmecoError("AMECO archive member exceeds the reader's limits.")
        total += info.file_size
        members.append((int(match[1]), info))
    numbers = [number for number, _ in members]
    if total > _MAX_TOTAL or len(set(numbers)) != len(numbers):
        raise AmecoError("AMECO archive exceeds the reader's limits or repeats a chapter.")
    return sorted(members, key=lambda member: member[0])


def _years(header: list[str]) -> list[int]:
    if header[:5] != _HEAD:
        raise AmecoError("AMECO header must start with CODE;COUNTRY;SUB-CHAPTER;TITLE;UNIT.")
    fields = header[5:-1] if header and header[-1] == "" else header[5:]
    if not fields or any(_YEAR.fullmatch(field) is None for field in fields):
        raise AmecoError("AMECO header years are invalid.")
    years = [int(field) for field in fields]
    if years != list(range(years[0], years[0] + len(years))):
        raise AmecoError("AMECO header years must be consecutive.")
    return years


def ameco_rows(path: Path) -> Iterator[tuple[str, str, str, str, str, str, int, str]]:
    """(geo, variable, country, sub_chapter, title, unit, year, value) for each value."""
    if path.stat().st_size > _MAX_ARCHIVE:
        raise AmecoError("AMECO archive exceeds the reader's limits.")
    try:
        with ZipFile(path) as archive:
            for _, info in _members(archive):
                text = archive.read(info).decode("cp1252", errors="strict")
                if _CONTROL.search(text):
                    raise AmecoError("AMECO text holds control characters.")
                lines = text.split("\n")
                if lines and lines[-1] == "":
                    lines.pop()
                lines = [line[:-1] if line.endswith("\r") else line for line in lines]
                if not lines or any("\r" in line for line in lines):
                    raise AmecoError("Invalid AMECO line endings.")
                years = _years(lines[0].split(";"))
                width = 5 + len(years)
                for line in lines[1:]:
                    fields = line.split(";")
                    if len(fields) == width + 1 and fields[-1] == "":
                        fields.pop()
                    if len(fields) != width:
                        raise AmecoError("AMECO line width differs from its header.")
                    code = _CODE.fullmatch(fields[0])
                    if code is None:
                        raise AmecoError(f"Invalid AMECO series code {fields[0][:40]!r}.")
                    country, sub_chapter, title, unit = fields[1:5]
                    for year, raw in zip(years, fields[5:], strict=True):
                        value = raw.rstrip(" ")
                        if value == "NA":
                            continue
                        if _NUMBER.fullmatch(value) is None:
                            raise AmecoError("AMECO value is neither a number nor NA.")
                        yield code[1], code[2], country, sub_chapter, title, unit, year, value
    except (BadZipFile, KeyError, OSError, RuntimeError, UnicodeDecodeError) as exc:
        raise AmecoError("Invalid or unreadable AMECO archive.") from exc
