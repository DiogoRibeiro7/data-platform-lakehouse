"""Curate pinned canonical files into immutable, validated local Silver Parquet."""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import math
import os
import re
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Protocol, cast

from data_platform_lakehouse.curation.ameco import AMECO_COLUMNS, AmecoError, ameco_rows
from data_platform_lakehouse.curation.oil_bulletin import (
    PRICE_COLUMNS,
    PRICE_SHEETS,
    RATE_COLUMNS,
    RATE_SHEETS,
    OilBulletinError,
    price_rows,
    rate_rows,
)
from data_platform_lakehouse.curation.xlsx import XlsxError, flat_rows
from data_platform_lakehouse.raw.inventory import Inventory, InventoryFile
from data_platform_lakehouse.raw.mirror import RawResolver

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SDMX_CODE = re.compile(r"[A-Z][A-Z0-9_]*")
_INTEGER_TEXT = re.compile(r"[+-]?[0-9]+")
_POSITION_KEY = re.compile(r"0|[1-9][0-9]*")
_TABLE_ID = re.compile(r"[a-z0-9][a-z0-9-]*\.[a-z][a-z0-9_]*")
_TYPES = {"VARCHAR", "BIGINT", "INTEGER", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP"}
# Provider response formats are flattened by a reviewed adapter into typed rows first.
ADAPTED_FORMATS = {
    "jsonstat",
    "worldbank-json",
    "sdmx-csv",
    "xlsx-flat",
    "ameco-zip",
    "ec-oil-bulletin-prices",
    "ec-oil-bulletin-rates",
}
# Formats that read one named worksheet, with the sheets each accepts (None: any name).
_SHEETS: dict[str, frozenset[str] | None] = {
    "xlsx-flat": None,
    "ec-oil-bulletin-prices": PRICE_SHEETS,
    "ec-oil-bulletin-rates": frozenset(RATE_SHEETS),
}
_FORMATS = {"csv", "csv.gz", "parquet", "json", "jsonl"} | ADAPTED_FORMATS
_MAX_RECIPE = 1024 * 1024
_MAX_ADAPTED = 64 * 1024 * 1024
_WORLD_BANK_COLUMNS = (
    "indicator_id",
    "indicator",
    "country_id",
    "country",
    "countryiso3code",
    "date",
    "value",
    "unit",
    "obs_status",
    "decimal",
)


class CurationError(ValueError):
    """The recipe, source schema, quality gate or output integrity is invalid."""


class Connection(Protocol):
    """Small typed subset of the existing optional DuckDB runtime."""

    def execute(self, query: str, parameters: list[object] | None = None) -> Connection: ...
    def fetchone(self) -> tuple[object, ...] | None: ...
    def fetchall(self) -> list[tuple[object, ...]]: ...
    def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class Column:
    """Explicit analytical field and nullability contract."""

    name: str
    kind: str
    nullable: bool


@dataclass(frozen=True, slots=True)
class Table:
    """Declarative table model over selected canonical file identities."""

    dataset_id: str
    sources: tuple[InventoryFile, ...]
    format: str
    columns: tuple[Column, ...]
    grain: tuple[str, ...]
    expected_rows: int | None
    sheet: str | None = None
    omit_rows_without: tuple[str, ...] = ()
    """Nullable columns: a row in which every one of them is null is omitted before the gates."""


@dataclass(frozen=True, slots=True)
class Plan:
    """Validated recipe bound to the independent registry inventory."""

    inventory: Inventory
    recipe_sha256: str
    tables: tuple[Table, ...]


def _mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise CurationError("Expected a recipe JSON object.")
    return cast(dict[str, object], value)


def _string(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise CurationError("Expected a nonempty recipe string.")
    return value


def _list(value: object) -> list[object]:
    if not isinstance(value, list) or not value:
        raise CurationError("Expected a nonempty recipe list.")
    return cast(list[object], value)


def _column(value: object) -> Column:
    raw = _mapping(value)
    if set(raw) != {"name", "type", "nullable"}:
        raise CurationError("Expected name, type and nullable in each column.")
    name = _string(raw["name"])
    kind = _string(raw["type"])
    nullable = raw["nullable"]
    if _IDENTIFIER.fullmatch(name) is None or kind not in _TYPES:
        raise CurationError("Invalid column identifier or unsupported SQL type.")
    if not isinstance(nullable, bool):
        raise CurationError("Column nullability must be boolean.")
    return Column(name, kind, nullable)


def read_plan(recipe: Path, inventory: Inventory) -> Plan:
    """Validate all models and exact source membership before any data access."""
    with recipe.open("rb") as stream:
        payload = stream.read(_MAX_RECIPE + 1)
    if len(payload) > _MAX_RECIPE:
        raise CurationError("Recipe exceeds 1 MiB.")
    try:
        raw = _mapping(json.loads(payload))
    except ValueError as exc:
        raise CurationError("Invalid recipe JSON.") from exc
    if (
        set(raw) != {"schema_version", "tables"}
        or type(raw["schema_version"]) is not int
        or raw["schema_version"] != 1
    ):
        raise CurationError("Expected a v1 generic Silver recipe.")
    by_path = {item.path: item for item in inventory.files}
    tables: list[Table] = []
    ids: set[str] = set()
    for entry in _list(raw["tables"]):
        item = _mapping(entry)
        required = {"dataset_id", "sources", "format", "columns", "grain"}
        optional = {"expected_rows", "omit_rows_without"}
        if item.get("format") in _SHEETS:
            optional.add("sheet")
        if not required <= set(item) or set(item) - required - optional:
            raise CurationError("Invalid table recipe fields.")
        dataset_id = _string(item["dataset_id"])
        kind = _string(item["format"])
        if _TABLE_ID.fullmatch(dataset_id) is None or dataset_id in ids or kind not in _FORMATS:
            raise CurationError("Invalid, duplicate or unsupported table model.")
        ids.add(dataset_id)
        source_paths = tuple(_string(path) for path in _list(item["sources"]))
        if len(set(source_paths)) != len(source_paths) or any(
            path not in by_path for path in source_paths
        ):
            raise CurationError("Source paths must uniquely identify canonical inventory files.")
        columns = tuple(_column(value) for value in _list(item["columns"]))
        sheet: str | None = None
        if kind in _SHEETS:
            sheet = _string(item.get("sheet"))
            if not sheet.strip() or len(sheet) > 31:
                raise CurationError("XLSX recipe requires an exact worksheet name.")
            allowed = _SHEETS[kind]
            if allowed is not None and sheet not in allowed:
                raise CurationError("The worksheet is not one this adapter reads.")
        if kind == "xlsx-flat" and any(column.kind in {"DATE", "TIMESTAMP"} for column in columns):
            raise CurationError("Flat XLSX curation does not interpret date formats.")
        names = {column.name.casefold() for column in columns}
        if len(names) != len(columns):
            raise CurationError("Duplicate column names.")
        nonnull = {column.name for column in columns if not column.nullable}
        grain = tuple(_string(value) for value in _list(item["grain"]))
        if len(set(grain)) != len(grain) or not set(grain) <= nonnull:
            raise CurationError("Grain must select unique nonnullable columns.")
        expected_raw = item.get("expected_rows")
        expected: int | None = None
        if expected_raw is not None:
            if (
                not isinstance(expected_raw, int)
                or isinstance(expected_raw, bool)
                or expected_raw < 1
            ):
                raise CurationError("Expected rows must be a positive integer.")
            expected = expected_raw
        omit: tuple[str, ...] = ()
        if "omit_rows_without" in item:
            omit = tuple(_string(value) for value in _list(item["omit_rows_without"]))
            nullable = {column.name for column in columns if column.nullable}
            # Grain columns are nonnullable, so an omitted row can never be part of the grain.
            if len(set(omit)) != len(omit) or not set(omit) <= nullable:
                raise CurationError("Omitted-row columns must be unique nullable columns.")
        tables.append(
            Table(
                dataset_id,
                tuple(by_path[path] for path in source_paths),
                kind,
                columns,
                grain,
                expected,
                sheet,
                omit,
            )
        )
    return Plan(inventory, hashlib.sha256(payload).hexdigest(), tuple(tables))


def _identifier(name: str) -> str:
    # Called only for identifiers that passed the restricted recipe grammar.
    return f'"{name}"'


def _schema(table: Table) -> str:
    return ", ".join(f"'{column.name}': '{column.kind}'" for column in table.columns)


def _csv_header(path: Path, table: Table) -> None:
    """Compare the real header, not names supplied positionally to DuckDB."""
    if table.format == "csv.gz":
        with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as stream:
            header = next(csv.reader(stream, strict=True), None)
    else:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            header = next(csv.reader(stream, strict=True), None)
    if header != [column.name for column in table.columns]:
        raise CurationError("CSV header does not match the ordered recipe schema.")


def _scan(connection: Connection, table: Table, path: Path) -> str:
    """Build only allowlisted, parameterized local scans; never execute recipe SQL."""
    if table.format in {"csv", "csv.gz"}:
        _csv_header(path, table)
        compression = "gzip" if table.format == "csv.gz" else "none"
        return (
            f"read_csv(?, header=true, auto_detect=false, columns={{{_schema(table)}}}, "
            f"delim=',', compression='{compression}', strict_mode=true, ignore_errors=false)"
        )
    if table.format == "parquet":
        cursor = connection.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(path)])
        fields = cursor.fetchall()
        expected_schema = [(column.name, column.kind) for column in table.columns]
        if [(row[0], row[1]) for row in fields] != expected_schema:
            raise CurationError("Parquet source schema does not match the recipe.")
        return "read_parquet(?)"
    # Adapted formats arrive here as newline-delimited JSON already typed by their adapter.
    json_format = "array" if table.format == "json" else "newline_delimited"
    return (
        f"read_json(?, format='{json_format}', records=true, "
        f"columns={{{_schema(table)}}}, ignore_errors=false)"
    )


def _typed(value: object, kind: str) -> object:
    """Convert one adapted field to its declared type, failing on anything ambiguous."""
    if value is None or value == "":
        return None
    try:
        if kind in {"INTEGER", "BIGINT"}:
            # Integer text is parsed exactly (no float round trip, so BIGINT keeps every digit).
            if isinstance(value, str):
                if not _INTEGER_TEXT.fullmatch(value):
                    raise ValueError
                return int(value)
            if type(value) is int:
                return value
            if type(value) is float and value.is_integer():
                return int(value)
            raise ValueError
        if kind == "DOUBLE":
            if isinstance(value, bool):
                raise ValueError
            number = float(cast(str | int | float, value))
            if not math.isfinite(number):
                raise ValueError
            return number
        if kind == "BOOLEAN":
            if isinstance(value, bool):
                return value
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        raise CurationError("Adapted value does not match its declared type.") from None
    return str(value)


class _DuplicateKeyError(ValueError):
    """A JSON object repeats a key, which the standard parser would resolve silently."""


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise _DuplicateKeyError
    return result


def _load_json(path: Path) -> object:
    if path.stat().st_size > _MAX_ADAPTED:
        raise CurationError("Provider response exceeds the adapter size limit.")
    try:
        return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
    except _DuplicateKeyError:
        raise CurationError("Provider response repeats a JSON object key.") from None
    except (UnicodeDecodeError, ValueError):
        raise CurationError("Provider response is not valid UTF-8 JSON.") from None


def _cube_positions(container: dict[str, object], total: int) -> set[int]:
    """Positions of a sparse JSON-stat object; keys must be canonical decimal positions."""
    positions: set[int] = set()
    for key in container:
        if not _POSITION_KEY.fullmatch(key):
            raise CurationError("JSON-stat cell key is not a canonical position.")
        positions.add(int(key))
    if any(position >= total for position in positions):
        raise CurationError("JSON-stat cell outside the cube.")
    return positions


def _header_count(header: dict[str, object], field: str) -> int:
    """World Bank page metadata arrive as integers or as decimal text; accept both exactly."""
    value = header.get(field)
    if type(value) is int:
        return value
    if isinstance(value, str) and re.fullmatch(r"[0-9]+", value):
        return int(value)
    raise CurationError(f"World Bank response has an invalid {field!r} field.")


def _jsonstat_rows(path: Path, table: Table) -> Iterator[dict[str, object]]:
    """Flatten a JSON-stat 2.0 dataset: one row per cell that has a value or a status.

    Columns are the dimension ids in order, then ``value`` and ``status``. Cells are addressed
    in row-major order, the last dimension varying fastest, as the format defines.
    """
    doc = _load_json(path)
    if not isinstance(doc, dict) or doc.get("class") != "dataset" or doc.get("version") != "2.0":
        raise CurationError("Expected a JSON-stat 2.0 dataset.")
    ids, sizes, dimensions = doc.get("id"), doc.get("size"), doc.get("dimension")
    if (
        not isinstance(ids, list)
        or not isinstance(sizes, list)
        or not isinstance(dimensions, dict)
        or len(ids) != len(sizes)
        or not all(isinstance(i, str) for i in ids)
        or not all(isinstance(n, int) and n > 0 for n in sizes)
    ):
        raise CurationError("Malformed JSON-stat dimensions.")
    if [column.name for column in table.columns] != [*ids, "value", "status"]:
        raise CurationError("JSON-stat columns must be the dimension ids, then value and status.")
    codes: list[list[str]] = []
    for dimension, size in zip(ids, sizes, strict=True):
        entry = dimensions.get(dimension)
        category = entry.get("category") if isinstance(entry, dict) else None
        if not isinstance(category, dict):
            raise CurationError("JSON-stat dimension has no category.")
        index = category.get("index")
        if isinstance(index, list):
            ordered = [str(code) for code in index]
        elif isinstance(index, dict):
            # An object index maps each code to its position: those positions must be exactly
            # 0..size-1, or sorting by them would silently move categories.
            places = list(index.values())
            if any(type(place) is not int for place in places) or sorted(
                cast(list[int], places)
            ) != list(range(size)):
                raise CurationError("JSON-stat category positions must be exactly 0..size-1.")
            ordered = [str(code) for code, _ in sorted(index.items(), key=lambda item: item[1])]
        elif isinstance(category.get("label"), dict) and len(category["label"]) == 1:
            ordered = [str(next(iter(category["label"])))]
        else:
            raise CurationError("JSON-stat category index is missing.")
        if len(ordered) != size or len(set(ordered)) != size:
            raise CurationError("JSON-stat category index does not match the declared size.")
        codes.append(ordered)
    total = math.prod(sizes)
    values, status = doc.get("value"), doc.get("status")

    def cell(container: object, position: int) -> object:
        if isinstance(container, dict):
            return container.get(str(position))
        if isinstance(container, list):
            return container[position] if position < len(container) else None
        return container if isinstance(container, str) else None

    if isinstance(values, dict):
        positions = _cube_positions(values, total)
    elif isinstance(values, list):
        if len(values) != total:
            raise CurationError("JSON-stat value array does not match the cube size.")
        positions = set(range(total))
    else:
        raise CurationError("JSON-stat values are missing.")
    # A status-only cell is still a row, whichever encoding the status uses. A single status
    # string applies to the cells that have values.
    if isinstance(status, dict):
        positions |= _cube_positions(status, total)
    elif isinstance(status, list):
        if len(status) != total:
            raise CurationError("JSON-stat status array does not match the cube size.")
        positions |= {position for position, flag in enumerate(status) if flag is not None}
    elif status is not None and not isinstance(status, str):
        raise CurationError("JSON-stat status must be an object, an array or a string.")
    kinds = {column.name: column.kind for column in table.columns}
    for position in sorted(positions):
        value, flag = cell(values, position), cell(status, position)
        if value is None and flag is None:
            continue
        row: dict[str, object] = {}
        remainder = position
        for dimension, size, ordered in reversed(list(zip(ids, sizes, codes, strict=True))):
            remainder, offset = divmod(remainder, size)
            row[dimension] = _typed(ordered[offset], kinds[dimension])
        row["value"] = _typed(value, kinds["value"])
        row["status"] = _typed(flag, kinds["status"])
        yield row


def _worldbank_rows(path: Path, table: Table) -> Iterator[dict[str, object]]:
    """Flatten one complete World Bank API v2 page into indicator-country-year rows."""
    doc = _load_json(path)
    if (
        not isinstance(doc, list)
        or len(doc) != 2
        or not isinstance(doc[0], dict)
        or not isinstance(doc[1], list)
    ):
        raise CurationError("Expected a World Bank API v2 response.")
    header, records = doc
    if (
        _header_count(header, "page") != 1
        or _header_count(header, "pages") != 1
        or _header_count(header, "total") != len(records)
    ):
        raise CurationError("World Bank response must be one complete page.")
    if tuple(column.name for column in table.columns) != _WORLD_BANK_COLUMNS:
        raise CurationError("World Bank columns must follow the adapter's fixed schema.")
    kinds = {column.name: column.kind for column in table.columns}
    for record in records:
        if not isinstance(record, dict):
            raise CurationError("Malformed World Bank record.")
        indicator, country = record.get("indicator") or {}, record.get("country") or {}
        raw = {
            "indicator_id": indicator.get("id"),
            "indicator": indicator.get("value"),
            "country_id": country.get("id"),
            "country": country.get("value"),
            "countryiso3code": record.get("countryiso3code"),
            "date": record.get("date"),
            "value": record.get("value"),
            "unit": record.get("unit"),
            "obs_status": record.get("obs_status"),
            "decimal": record.get("decimal"),
        }
        yield {name: _typed(value, kinds[name]) for name, value in raw.items()}


def _sdmx_rows(path: Path, table: Table) -> Iterator[dict[str, object]]:
    """Keep the upper-case columns of an SDMX-CSV file (labelled variant), dropping the rest.

    The rule is the header's spelling: a column is kept when its name is an upper-case
    identifier (REF_AREA, TIME_PERIOD, OBS_VALUE, STRUCTURE_NAME) and dropped otherwise
    ("Reference area", "Measure"). Standard columns such as STRUCTURE_NAME hold text, not codes,
    and are kept because their header is upper case. The recipe must declare every kept column,
    in file order, so nothing is selected silently.
    """
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, None)
        if header is None:
            raise CurationError("Empty SDMX-CSV file.")
        positions = [index for index, name in enumerate(header) if _SDMX_CODE.fullmatch(name)]
        names = [header[index] for index in positions]
        if names != [column.name for column in table.columns]:
            raise CurationError("SDMX-CSV columns must be every code column, in file order.")
        kinds = [column.kind for column in table.columns]
        for row in reader:
            if len(row) != len(header):
                raise CurationError("SDMX-CSV row length differs from the header.")
            yield {
                name: _typed(row[index], kind)
                for name, index, kind in zip(names, positions, kinds, strict=True)
            }


def _xlsx_rows(path: Path, table: Table) -> Iterator[dict[str, object]]:
    """Convert literal cells through the same typed provider adapter contract."""
    if table.sheet is None:
        raise CurationError("XLSX recipe requires an exact worksheet name.")
    header = tuple(column.name for column in table.columns)
    try:
        for values in flat_rows(path, table.sheet, header):
            yield {
                column.name: _typed(value, column.kind)
                for column, value in zip(table.columns, values, strict=True)
            }
    except XlsxError as exc:
        raise CurationError(str(exc)) from exc


def _fixed(table: Table, names: tuple[str, ...], adapter: str) -> dict[str, str]:
    if tuple(column.name for column in table.columns) != names:
        raise CurationError(f"{adapter} columns must follow the adapter's fixed schema.")
    return {column.name: column.kind for column in table.columns}


def _ameco_rows(path: Path, table: Table) -> Iterator[dict[str, object]]:
    """One row per AMECO series and year with a value (``curation.ameco``)."""
    kinds = _fixed(table, AMECO_COLUMNS, "AMECO")
    try:
        for values in ameco_rows(path):
            yield {
                name: _typed(value, kinds[name])
                for name, value in zip(AMECO_COLUMNS, values, strict=True)
            }
    except AmecoError as exc:
        raise CurationError(str(exc)) from exc


def _oil_bulletin_rows(path: Path, table: Table) -> Iterator[dict[str, object]]:
    """Weekly Oil Bulletin price history or rates sheet (``curation.oil_bulletin``)."""
    if table.sheet is None:
        raise CurationError("XLSX recipe requires an exact worksheet name.")
    prices = table.format == "ec-oil-bulletin-prices"
    names = PRICE_COLUMNS if prices else RATE_COLUMNS
    kinds = _fixed(table, names, "Oil Bulletin")
    rows: Iterator[tuple[str | None, ...]] = (
        price_rows(path, table.sheet) if prices else rate_rows(path, table.sheet)
    )
    try:
        for values in rows:
            yield {
                name: _typed(value, kinds[name]) for name, value in zip(names, values, strict=True)
            }
    except OilBulletinError as exc:
        raise CurationError(str(exc)) from exc


_ADAPTERS = {
    "jsonstat": _jsonstat_rows,
    "worldbank-json": _worldbank_rows,
    "sdmx-csv": _sdmx_rows,
    "xlsx-flat": _xlsx_rows,
    "ameco-zip": _ameco_rows,
    "ec-oil-bulletin-prices": _oil_bulletin_rows,
    "ec-oil-bulletin-rates": _oil_bulletin_rows,
}


def _adapt(path: Path, table: Table, target: Path) -> None:
    """Write the adapter's typed rows as newline-delimited JSON for the standard typed reader."""
    with target.open("w", encoding="utf-8") as output:
        for row in _ADAPTERS[table.format](path, table):
            output.write(json.dumps(row, allow_nan=False, sort_keys=False) + "\n")


def _count(connection: Connection, query: str, parameters: list[object] | None = None) -> int:
    result = connection.execute(query, parameters).fetchone()
    if result is None or type(result[0]) is not int:
        raise CurationError("Quality check did not return an integer count.")
    return result[0]


def _digest(path: Path) -> tuple[str, int]:
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        size = os.fstat(stream.fileno()).st_size
    return digest, size


def _publish(source: Path, target: Path) -> None:
    """Publish a staged immutable file without overwriting an existing identity."""
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        target.hardlink_to(source)
    except FileExistsError:
        if target.is_symlink() or not target.is_file() or _digest(target) != _digest(source):
            raise CurationError("Existing immutable output is corrupt.") from None


def _without_values(table: Table) -> str:
    """The condition of a row the recipe omits: every listed column is null."""
    return " AND ".join(f"{_identifier(name)} IS NULL" for name in table.omit_rows_without)


def _omit_rows(connection: Connection, table: Table) -> int:
    """Delete the rows the recipe omits and return how many there were."""
    if not table.omit_rows_without:
        return 0
    before = _count(connection, "SELECT count(*) FROM silver_rows")
    connection.execute(f"DELETE FROM silver_rows WHERE {_without_values(table)}")
    return before - _count(connection, "SELECT count(*) FROM silver_rows")


def validate_silver_rows(connection: Connection, table: Table) -> int:
    """Check the typed silver_rows relation against its schema and natural grain."""
    fields = connection.execute("DESCRIBE silver_rows").fetchall()
    expected_schema = [(column.name, column.kind) for column in table.columns]
    if [(row[0], row[1]) for row in fields] != expected_schema:
        raise CurationError("Curated schema differs from the declared model.")
    rows = _count(connection, "SELECT count(*) FROM silver_rows")
    if not rows or (table.expected_rows is not None and rows != table.expected_rows):
        raise CurationError("Empty table or unexpected row count.")
    if table.omit_rows_without and _count(
        connection, f"SELECT count(*) FROM silver_rows WHERE {_without_values(table)}"
    ):
        raise CurationError("Rows the recipe omits remain in the table.")
    invalid = [
        f"{_identifier(column.name)} IS NULL" for column in table.columns if not column.nullable
    ]
    invalid.extend(
        f"NOT isfinite({_identifier(column.name)})"
        for column in table.columns
        if column.kind == "DOUBLE"
    )
    invalid_query = "SELECT count(*) FROM silver_rows WHERE " + " OR ".join(invalid)
    if invalid and _count(connection, invalid_query):
        raise CurationError("Nullability or finite-value quality gate failed.")
    grain = ", ".join(_identifier(name) for name in table.grain)
    if _count(
        connection,
        f"SELECT count(*) FROM (SELECT {grain} FROM silver_rows "
        f"GROUP BY {grain} HAVING count(*) > 1)",
    ):
        raise CurationError("Duplicate natural grain.")
    return rows


def _curate_table(
    connection: Connection, table: Table, resolver: RawResolver, output: Path
) -> tuple[dict[str, object], int]:
    """Materialize typed rows, enforce quality and independently verify round-trip.

    Returns the table's manifest entry and the number of rows the recipe omitted.
    """
    connection.execute("DROP TABLE IF EXISTS silver_rows")
    with tempfile.TemporaryDirectory() as adapted_dir:
        for index, source in enumerate(table.sources):
            resolved = resolver.resolve(source.pin)
            path = resolved.path
            if table.format in ADAPTED_FORMATS:
                path = Path(adapted_dir) / f"{index}.jsonl"
                _adapt(resolved.path, table, path)
            scan = _scan(connection, table, path)
            command = "INSERT INTO silver_rows" if index else "CREATE TEMP TABLE silver_rows AS"
            connection.execute(f"{command} SELECT * FROM {scan}", [str(path)])

    omitted = _omit_rows(connection, table)
    rows = validate_silver_rows(connection, table)
    grain = ", ".join(_identifier(name) for name in table.grain)
    connection.execute(
        f"COPY (SELECT * FROM silver_rows ORDER BY {grain}) "
        "TO ? (FORMAT PARQUET, COMPRESSION zstd)",
        [str(output)],
    )
    if _count(connection, "SELECT count(*) FROM read_parquet(?)", [str(output)]) != rows:
        raise CurationError("Parquet row conservation failed.")
    for difference in (
        "SELECT * FROM silver_rows EXCEPT ALL SELECT * FROM read_parquet(?)",
        "SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM silver_rows",
    ):
        if _count(connection, f"SELECT count(*) FROM ({difference})", [str(output)]):
            raise CurationError("Parquet values differ from the curated table.")
    digest, size = _digest(output)
    # The entry keeps the v1 shape every catalogue reader checks; the recipe hash binds the rule.
    entry: dict[str, object] = {
        "dataset_id": table.dataset_id,
        "layer": "silver",
        "model_version": 1,
        "format": table.format,
        "columns": [
            {"name": column.name, "type": column.kind, "nullable": column.nullable}
            for column in table.columns
        ],
        "grain": list(table.grain),
        "rows": rows,
        "sources": [
            {
                "dataset_id": source.dataset_id,
                "path": source.path,
                "sha256": source.pin.sha256,
                "size_bytes": source.pin.size_bytes,
            }
            for source in table.sources
        ],
        "parquet_sha256": digest,
        "size_bytes": size,
        "artifact": f"parquet/{digest}.parquet",
    }
    return entry, omitted


def curate(plan: Plan, resolver: RawResolver, output_root: Path) -> dict[str, object]:
    """Stage an entire batch before exposing its immutable success manifest.

    Valid content-addressed artifacts can remain after a publication failure,
    but a manifest is exposed only after every table passed its quality gates.
    """
    root = output_root.expanduser().resolve()
    if root.is_relative_to(resolver.cache_root) or resolver.cache_root.is_relative_to(root):
        raise CurationError("Curated output must not overlap the raw cache.")
    module = import_module("duckdb")
    connection = cast(Connection, module.connect(":memory:"))
    try:
        connection.execute("SET autoinstall_known_extensions = false")
        connection.execute("SET threads = 1")
        version = connection.execute("SELECT version()").fetchone()
        if version is None or not isinstance(version[0], str):
            raise CurationError("Could not identify the analytical engine.")
        root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=root) as directory:
            stage = Path(directory)
            tables: list[dict[str, object]] = []
            omitted: dict[str, int] = {}
            for index, table in enumerate(plan.tables):
                stage_path = stage / f"{index}.parquet"
                entry, count = _curate_table(connection, table, resolver, stage_path)
                tables.append(entry)
                if table.omit_rows_without:
                    omitted[table.dataset_id] = count
            manifest: dict[str, object] = {
                "schema_version": 1,
                "family": "generic-silver",
                "registry": {"repository": "DiogoRibeiro7/data", "commit": plan.inventory.commit},
                "inventory_sha256": plan.inventory.manifest_sha256,
                "catalog_sha256": plan.inventory.catalog_sha256,
                "recipe_sha256": plan.recipe_sha256,
                "engine_version": version[0],
                "tables": tables,
            }
            payload = (json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n").encode()
            identity = hashlib.sha256(payload).hexdigest()
            for index, metadata in enumerate(tables):
                _publish(stage / f"{index}.parquet", root / str(metadata["artifact"]))
            manifest_path = stage / "manifest.json"
            manifest_path.write_bytes(payload)
            relative = f"manifests/{identity}.json"
            _publish(manifest_path, root / relative)
            result: dict[str, object] = {
                "manifest_sha256": identity,
                "manifest": relative,
                "table_count": len(tables),
                "tables": tables,
            }
            # Only a recipe that omits rows adds the key, so existing results keep their bytes.
            if omitted:
                result["omitted_rows"] = omitted
            return result
    finally:
        connection.close()
