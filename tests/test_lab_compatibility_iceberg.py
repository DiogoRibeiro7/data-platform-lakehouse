"""Byte-equality of the Iceberg catalogue and table store with data-platform-lab.

The keyword arguments ``build_catalog`` passes to PyIceberg's ``load_catalog`` (the catalogue
type, the ``postgresql://`` to ``postgresql+psycopg://`` rewrite of ``_sqlalchemy_dsn``, the
warehouse and the ``s3.*`` properties, in order), its errors when PyIceberg is missing or
incomplete, the ``IcebergCatalogConfig`` fields and default region, the identifier checks and
every call ``IcebergTableStore`` makes on its catalogue, with each outcome and error message, must
not change when the lab starts importing these modules from here: the lab's smoke command, its
recovery drill and the catalogues they have written depend on them. Every expected value below
was computed by running the scenario code in this file against the lab's own modules at
``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``, with DataExcept 1.2.0, DuckDB 2.0.1
and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen here. All
inputs are neutral examples.
"""

from __future__ import annotations

import dataclasses
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import cache, partial
from importlib import import_module
from importlib.abc import Loader, MetaPathFinder
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from data_platform_lakehouse.iceberg import catalog as iceberg_catalog
from data_platform_lakehouse.iceberg import store as iceberg_store

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Scenario code. It was run against the lab's iceberg/catalog.py and iceberg/store.py at
# SOURCE_COMMIT to compute FROZEN, and the tests below run it, unchanged, against this package's
# modules. PyIceberg is replaced by stand-in ``pyiceberg`` and ``pyiceberg.catalog`` modules in
# ``sys.modules`` (the real ones, if imported, are put back afterwards) whose ``load_catalog``
# records the arguments it receives, and the catalogue by recording stand-ins that answer from
# scripted state, so every call the store makes is logged in order. One group reads real pyarrow
# tables. All names are neutral examples and the keys are fake.

ACCESS_KEY_ID = "example-access-key-id"
SECRET_ACCESS_KEY = "example-secret-access-key"  # not a credential
DSN = "postgresql://example:example@127.0.0.1:5432/example"
WAREHOUSE = "s3://example/iceberg"
ENDPOINT = "http://127.0.0.1:3900"
DSNS = [
    DSN,
    "postgresql+psycopg://example:example@127.0.0.1:5432/example",
    "postgresql+psycopg2://example:example@127.0.0.1:5432/example",
    "postgresql+asyncpg://example@127.0.0.1/example",
    "postgres://example:example@127.0.0.1:5432/example",
    "POSTGRESQL://example@127.0.0.1/example",
    " postgresql://example@127.0.0.1/example",
    "postgresql://",
    "postgresql+psycopg://",
    "postgresql://example@127.0.0.1/example?options=postgresql://",
    "postgresql:///example?host=/var/run/postgresql",
    "sqlite:///example.db",
    "sqlite://",
    "",
]
IDENTIFIERS: list[object] = [
    "analytics.events",
    "warehouse.analytics.events",
    "a.b.c.d",
    "a b.c d",
    "ünï.côdé",
    "analytics/x.events",
    "events",
    "",
    ".",
    "..",
    ".events",
    "analytics.",
    "analytics..events",
    " analytics.events",
    "analytics.events ",
    "analytics. events",
    "analytics\t.events",
    "analytics.events\n",
    chr(0xA0) + "analytics.events",
    1,
    None,
    b"analytics.events",
    ("analytics", "events"),
]
_ABSENT = object()
_PYICEBERG = ("pyiceberg", "pyiceberg.catalog")


def _show(value: Any) -> str:
    """``repr``, or the type name for an object without a ``repr`` of its own."""
    shown = repr(value)
    if shown == object.__repr__(value):
        shown = f"<{type(value).__name__}>"
    return shown


def _raised(error: BaseException) -> str:
    cause = "" if error.__cause__ is None else f" (from {type(error.__cause__).__name__})"
    return f"raised {type(error).__name__}: {error}{cause}"


class _Recorder:
    """The ordered log of every call made on the stand-ins, and of each step's outcome."""

    def __init__(self) -> None:
        self.log: list[str] = []

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [_show(item) for item in args]
        shown += [f"{key}={_show(item)}" for key, item in kwargs.items()]
        self.log.append(f"{name}({', '.join(shown)})")

    def step(self, function: Callable[[], Any]) -> Any:
        try:
            result = function()
        except Exception as error:
            self.log.append(_raised(error))
            return None
        self.log.append(f"returned {_show(result)}")
        return result


class _Named:
    """A stand-in value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


class NoSuchTableError(Exception):
    """Named like PyIceberg's error for a table the catalogue does not hold."""


class _Finder(MetaPathFinder, Loader):
    """A meta path finder whose ``pyiceberg.catalog`` raises ``error`` when it is imported."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def find_spec(self, fullname: str, path: Any, target: Any = None) -> ModuleSpec | None:
        return ModuleSpec(fullname, self) if fullname == "pyiceberg.catalog" else None

    def create_module(self, spec: ModuleSpec) -> None:
        return None

    def exec_module(self, module: ModuleType) -> None:
        raise self.error


def _package() -> ModuleType:
    package = ModuleType("pyiceberg")
    package.__path__ = []
    return package


def _catalog_module(**attributes: Any) -> ModuleType:
    module = ModuleType("pyiceberg.catalog")
    for name, value in attributes.items():
        setattr(module, name, value)
    return module


@contextmanager
def _pyiceberg(package: Any, catalog: Any, finder: _Finder | None = None) -> Iterator[None]:
    """Put stand-ins (``None`` hides a module, ``_ABSENT`` removes it) in ``sys.modules``."""
    saved = {name: sys.modules[name] for name in _PYICEBERG if name in sys.modules}
    for name, module in zip(_PYICEBERG, (package, catalog), strict=True):
        if module is _ABSENT:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module
    if finder is not None:
        sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        if finder is not None:
            sys.meta_path.remove(finder)
        for name in _PYICEBERG:
            if name in saved:
                sys.modules[name] = saved[name]
            else:
                sys.modules.pop(name, None)


def _recording_load_catalog(recorder: _Recorder, result: Any) -> Callable[..., Any]:
    def load_catalog(*args: Any, **kwargs: Any) -> Any:
        recorder.record("load_catalog", *args, **kwargs)
        return result

    return load_catalog


def _config(catalog: Any, **changes: Any) -> Any:
    values: dict[str, Any] = {
        "catalog_name": "example",
        "postgres_dsn": DSN,
        "warehouse": WAREHOUSE,
        "s3_endpoint": ENDPOINT,
        "s3_access_key_id": ACCESS_KEY_ID,
        "s3_secret_access_key": SECRET_ACCESS_KEY,
    }
    values.update(changes)
    return catalog.IcebergCatalogConfig(**values)


def _build(catalog: Any, config: Any, result: Any = _ABSENT) -> list[str]:
    """Build ``config`` with a ``load_catalog`` stand-in that returns ``result``."""
    recorder = _Recorder()
    result = _Named("<catalog>") if result is _ABSENT else result
    load_catalog = _recording_load_catalog(recorder, result)
    with _pyiceberg(_package(), _catalog_module(load_catalog=load_catalog)):
        built = recorder.step(lambda: catalog.build_catalog(config))
    recorder.log.append(f"returned what load_catalog returned: {built is result}")
    return recorder.log


def load_catalog_arguments(catalog: Any) -> dict[str, list[str]]:
    logs = {
        "default region": _build(catalog, _config(catalog)),
        "explicit region": _build(catalog, _config(catalog, s3_region="example-region-1")),
        "empty values": _build(catalog, catalog.IcebergCatalogConfig("", "", "", "", "", "", "")),
        "values are not checked": _build(
            catalog, _config(catalog, warehouse=None, s3_endpoint=1, s3_region=b"r")
        ),
        "a DSN that is not a string": _build(catalog, _config(catalog, postgres_dsn=None)),
    }
    for dsn in DSNS:
        logs[f"dsn {dsn!r}"] = _build(catalog, _config(catalog, postgres_dsn=dsn))
    return logs


def _load_error(catalog: Any, package: Any, module: Any, finder: _Finder | None) -> list[str]:
    recorder = _Recorder()
    with _pyiceberg(package, module, finder):
        recorder.step(lambda: catalog.build_catalog(_config(catalog)))
    return recorder.log


def load_catalog_errors(catalog: Any) -> dict[str, list[str]]:
    def failing(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("example: the catalogue refused the properties")

    missing_dependency = ModuleNotFoundError(
        "No module named 'example_dependency'", name="example_dependency"
    )
    cases: dict[str, tuple[Any, Any, _Finder | None]] = {
        "PyIceberg is not installed": (None, None, None),
        "pyiceberg has no catalog module": (_package(), _ABSENT, None),
        "a dependency of pyiceberg.catalog is missing": (
            _package(),
            _ABSENT,
            _Finder(missing_dependency),
        ),
        "pyiceberg.catalog fails to import": (
            _package(),
            _ABSENT,
            _Finder(ImportError("example: a broken PyIceberg installation")),
        ),
        "load_catalog is missing": (_package(), _catalog_module(), None),
        "load_catalog is None": (_package(), _catalog_module(load_catalog=None), None),
        "load_catalog is not callable": (
            _package(),
            _catalog_module(load_catalog="load_catalog"),
            None,
        ),
        "load_catalog raises": (_package(), _catalog_module(load_catalog=failing), None),
    }
    logs = {name: _load_error(catalog, *case) for name, case in cases.items()}
    logs["load_catalog returns None"] = _build(catalog, _config(catalog), result=None)
    return logs


def sqlalchemy_dsns(catalog: Any) -> dict[str, list[str]]:
    logs: dict[str, list[str]] = {}
    for dsn in [*DSNS, None, 1]:
        recorder = _Recorder()
        recorder.step(partial(catalog._sqlalchemy_dsn, dsn))
        logs[f"{dsn!r}"] = recorder.log
    return logs


def catalog_config(catalog: Any) -> dict[str, list[str]]:
    config_type = catalog.IcebergCatalogConfig
    config = _config(catalog)
    fields = [
        f"{field.name}: {field.type} = "
        + ("required" if field.default is dataclasses.MISSING else repr(field.default))
        for field in dataclasses.fields(config_type)
    ]
    recorder = _Recorder()
    recorder.step(lambda: setattr(config, "warehouse", "s3://other/iceberg"))
    recorder.step(lambda: config == _config(catalog))
    recorder.step(lambda: hash(config) == hash(_config(catalog)))
    recorder.step(lambda: config == _config(catalog, s3_region="garage"))
    recorder.step(lambda: config_type(catalog_name="example"))
    recorder.step(lambda: config_type("a", "b", "c", "d", "e", "f"))
    recorder.step(lambda: config_type("a", "b", "c", "d", "e", "f", "g", "h"))
    return {
        "fields": fields,
        "repr": [repr(config)],
        "behaviour": recorder.log,
        "frozen": [repr(config_type.__dataclass_params__.frozen)],
    }


def namespaces(store: Any) -> dict[str, list[str]]:
    logs: dict[str, list[str]] = {}
    for identifier in IDENTIFIERS:
        recorder = _Recorder()
        recorder.step(partial(store.IcebergTableStore._namespace, identifier))
        logs[f"{identifier!r}"] = recorder.log
    return logs


class _Column:
    def __init__(self, recorder: _Recorder, values: list[object]) -> None:
        self._recorder = recorder
        self._values = values

    def to_pylist(self) -> list[object]:
        self._recorder.record("column.to_pylist")
        return list(self._values)


class _Arrow:
    def __init__(self, recorder: _Recorder, columns: dict[str, Any], num_rows: Any) -> None:
        self._recorder = recorder
        self._columns = columns
        self._num_rows = num_rows

    @property
    def num_rows(self) -> Any:
        self._recorder.log.append("arrow.num_rows")
        return self._num_rows

    def column(self, name: Any) -> _Column:
        self._recorder.record("arrow.column", name)
        found = self._columns.get(name, KeyError(name))
        if isinstance(found, Exception):
            raise found
        return _Column(self._recorder, found)


class _Scan:
    def __init__(self, recorder: _Recorder, arrow: _Arrow) -> None:
        self._recorder = recorder
        self._arrow = arrow

    def to_arrow(self) -> _Arrow:
        self._recorder.record("scan.to_arrow")
        return self._arrow


class _Table:
    def __init__(self, recorder: _Recorder, identifier: str, arrow: _Arrow) -> None:
        self._recorder = recorder
        self._identifier = identifier
        self._arrow = arrow

    def __repr__(self) -> str:
        return f"<table {self._identifier}>"

    def append(self, table_data: Any) -> None:
        self._recorder.record("table.append", table_data)

    def scan(self, *args: Any, **kwargs: Any) -> _Scan:
        self._recorder.record("table.scan", *args, **kwargs)
        return _Scan(self._recorder, self._arrow)


class _Catalog:
    """A catalogue holding one scripted Arrow result per table; other tables do not exist."""

    def __init__(self, recorder: _Recorder, arrows: dict[str, _Arrow]) -> None:
        self._recorder = recorder
        self._arrows = arrows
        self._tables: dict[str, _Table] = {}

    def _table(self, identifier: str) -> _Table:
        if identifier not in self._tables:
            arrow = self._arrows.get(identifier, _Arrow(self._recorder, {}, 0))
            self._tables[identifier] = _Table(self._recorder, identifier, arrow)
        return self._tables[identifier]

    def create_namespace_if_not_exists(self, namespace: Any) -> Any:
        self._recorder.record("catalog.create_namespace_if_not_exists", namespace)
        return _Named("<namespace properties>")

    def create_table_if_not_exists(self, identifier: str, schema: Any) -> Any:
        self._recorder.record("catalog.create_table_if_not_exists", identifier, schema)
        return self._table(identifier)

    def load_table(self, identifier: str) -> Any:
        self._recorder.record("catalog.load_table", identifier)
        if identifier not in self._arrows and identifier not in self._tables:
            raise NoSuchTableError(f"Table does not exist: {identifier}")
        return self._table(identifier)


SCHEMA = _Named("<schema>")
PAYLOAD = _Named("<arrow table>")
EVENTS = "analytics.events"


def _store_case(
    store: Any, columns: dict[str, Any], num_rows: Any, steps: Callable[[Any, _Recorder], None]
) -> list[str]:
    recorder = _Recorder()
    catalog = _Catalog(recorder, {EVENTS: _Arrow(recorder, columns, num_rows)})
    steps(store.IcebergTableStore(catalog), recorder)
    return recorder.log


def _ensure_namespaces(subject: Any, recorder: _Recorder) -> None:
    for namespace in [("analytics",), ("warehouse", "analytics"), (), "analytics"]:
        recorder.step(partial(subject.ensure_namespace, namespace))


def _ensure_tables(subject: Any, recorder: _Recorder) -> None:
    first = recorder.step(lambda: subject.ensure_table(EVENTS, SCHEMA))
    second = recorder.step(lambda: subject.ensure_table(EVENTS, SCHEMA))
    recorder.log.append(f"the same table: {first is second}")
    recorder.step(lambda: subject.ensure_table("warehouse.analytics.events", SCHEMA))
    recorder.step(lambda: subject.ensure_table("analytics.other", None))
    for identifier in ["events", ".events", "analytics.", 1]:
        recorder.step(partial(subject.ensure_table, identifier, SCHEMA))


def _appends(subject: Any, recorder: _Recorder) -> None:
    recorder.step(lambda: subject.append(EVENTS, PAYLOAD))
    recorder.step(lambda: subject.append(EVENTS, None))
    recorder.step(lambda: subject.append("analytics.missing", PAYLOAD))
    for identifier in ["analytics.", None]:
        recorder.step(partial(subject.append, identifier, PAYLOAD))


def _lookups(subject: Any, recorder: _Recorder) -> None:
    for field, value in [
        ("ingestion_id", "events:0:7"),
        ("ingestion_id", "events:0:9"),
        ("ingestion_id", None),
        ("value", 1),
        ("value", True),
        ("value", "1"),
        ("value", 2.5),
    ]:
        recorder.step(partial(subject.contains_value, EVENTS, field, value))


def _refused_lookups(subject: Any, recorder: _Recorder) -> None:
    for identifier, field in [
        (EVENTS, ""),
        (EVENTS, "   "),
        (EVENTS, "\t\n"),
        (EVENTS, None),
        (EVENTS, 1),
        (EVENTS, b"ingestion_id"),
        ("events", ""),
        (None, ""),
        ("analytics.missing", ""),
    ]:
        recorder.step(partial(subject.contains_value, identifier, field, "events:0:7"))


def _missing_fields(subject: Any, recorder: _Recorder) -> None:
    for field in ["missing", " ingestion_id ", "ambiguous", "typed"]:
        recorder.step(partial(subject.contains_value, EVENTS, field, "events:0:7"))
    recorder.step(lambda: subject.contains_value("analytics.missing", "ingestion_id", 1))


def _row_counts(subject: Any, recorder: _Recorder) -> None:
    recorder.step(lambda: subject.row_count(EVENTS))
    recorder.step(lambda: subject.row_count("analytics.missing"))
    for identifier in ["analytics", "analytics..events", None]:
        recorder.step(partial(subject.row_count, identifier))


def _counted(store: Any, num_rows: Any) -> list[str]:
    return _store_case(
        store,
        {},
        num_rows,
        lambda subject, recorder: recorder.step(lambda: subject.row_count(EVENTS)),
    )


def store_calls(store: Any) -> dict[str, list[str]]:
    columns: dict[str, Any] = {
        "ingestion_id": ["events:0:7", "events:0:8", None],
        "value": [1.0, 2],
        "ambiguous": ValueError("example: the field is ambiguous"),
        "typed": TypeError("example: the field has an unexpected type"),
    }
    logs = {
        "ensure_namespace": _store_case(store, columns, 3, _ensure_namespaces),
        "ensure_table": _store_case(store, columns, 3, _ensure_tables),
        "append": _store_case(store, columns, 3, _appends),
        "contains_value": _store_case(store, columns, 3, _lookups),
        "contains_value refused": _store_case(store, columns, 3, _refused_lookups),
        "contains_value missing fields": _store_case(store, columns, 3, _missing_fields),
        "row_count": _store_case(store, columns, 3, _row_counts),
    }
    for num_rows in [0, "4", 2.9, True, None, "four"]:
        logs[f"row_count num_rows={num_rows!r}"] = _counted(store, num_rows)
    return logs


class _ArrowCatalog:
    """A catalogue whose every table scans to the same real pyarrow table."""

    def __init__(self, arrow: Any) -> None:
        self._arrow = arrow

    def create_namespace_if_not_exists(self, namespace: Any) -> None:
        return None

    def create_table_if_not_exists(self, identifier: str, schema: Any) -> Any:
        return self.load_table(identifier)

    def load_table(self, identifier: str) -> Any:
        arrow = self._arrow

        class _Table:
            def scan(self, selected_fields: Any = None) -> Any:
                class _Scan:
                    def to_arrow(self) -> Any:
                        return arrow

                return _Scan()

        return _Table()


def arrow_tables(store: Any) -> dict[str, list[str]]:
    pa = import_module("pyarrow")
    events = pa.table({"event_id": ["smoke-1", None], "value": [1.0, 2.0]})
    duplicated = pa.Table.from_arrays([pa.array([1]), pa.array([2])], names=["x", "x"])
    empty = pa.table({"event_id": pa.array([], pa.string())})
    lookups: dict[str, tuple[Any, list[tuple[str, object]]]] = {
        "events": (
            events,
            [
                ("event_id", "smoke-1"),
                ("event_id", "smoke-2"),
                ("event_id", None),
                ("value", 1),
                ("missing", "smoke-1"),
            ],
        ),
        "duplicated": (duplicated, [("x", 1)]),
        "empty": (empty, [("event_id", "smoke-1")]),
    }
    logs: dict[str, list[str]] = {}
    for name, (arrow, fields) in lookups.items():
        recorder = _Recorder()
        subject = store.IcebergTableStore(_ArrowCatalog(arrow))
        for field, value in fields:
            recorder.step(partial(subject.contains_value, EVENTS, field, value))
        recorder.step(partial(subject.row_count, EVENTS))
        logs[name] = recorder.log
    return logs


def scenarios(catalog: Any, store: Any) -> dict[str, Callable[[], Any]]:
    """Every scenario group, by name; each returns its cases, in order."""
    return {
        "load_catalog arguments": lambda: load_catalog_arguments(catalog),
        "load_catalog errors": lambda: load_catalog_errors(catalog),
        "_sqlalchemy_dsn": lambda: sqlalchemy_dsns(catalog),
        "IcebergCatalogConfig": lambda: catalog_config(catalog),
        "identifiers": lambda: namespaces(store),
        "store calls": lambda: store_calls(store),
        "arrow tables": lambda: arrow_tables(store),
    }


FROZEN: dict[str, dict[str, list[str]]] = {
    "load_catalog arguments": {
        "default region": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "explicit region": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='example-region-1', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "empty values": [
            (
                "load_catalog('', type='sql', uri='', warehouse='', s3.endpoint='', "
                "s3.access-key-id='', s3.secret-access-key='', s3.region='', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "values are not checked": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg://example:example@127.0.0.1:5432/example', warehouse=None,"
                " s3.endpoint=1, s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region=b'r', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "a DSN that is not a string": [
            "raised AttributeError: 'NoneType' object has no attribute 'startswith'",
            "returned what load_catalog returned: False",
        ],
        "dsn 'postgresql://example:example@127.0.0.1:5432/example'": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgresql+psycopg://example:example@127.0.0.1:5432/example'": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgresql+psycopg2://example:example@127.0.0.1:5432/example'": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg2://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgresql+asyncpg://example@127.0.0.1/example'": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+asyncpg://example@127.0.0.1/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgres://example:example@127.0.0.1:5432/example'": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgres://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'POSTGRESQL://example@127.0.0.1/example'": [
            (
                "load_catalog('example', type='sql', uri='POSTGRESQL://example@127.0.0.1/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn ' postgresql://example@127.0.0.1/example'": [
            (
                "load_catalog('example', type='sql', uri=' postgresql://example@127.0.0.1/example',"
                " warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgresql://'": [
            (
                "load_catalog('example', type='sql', uri='postgresql+psycopg://', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgresql+psycopg://'": [
            (
                "load_catalog('example', type='sql', uri='postgresql+psycopg://', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgresql://example@127.0.0.1/example?options=postgresql://'": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg://example@127.0.0.1/example?options=postgresql://', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'postgresql:///example?host=/var/run/postgresql'": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg:///example?host=/var/run/postgresql', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'sqlite:///example.db'": [
            (
                "load_catalog('example', type='sql', uri='sqlite:///example.db', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn 'sqlite://'": [
            (
                "load_catalog('example', type='sql', uri='sqlite://', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
        "dsn ''": [
            (
                "load_catalog('example', type='sql', uri='', warehouse='s3://example/iceberg', "
                "s3.endpoint='http://127.0.0.1:3900', s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned <catalog>",
            "returned what load_catalog returned: True",
        ],
    },
    "load_catalog errors": {
        "PyIceberg is not installed": [
            (
                "raised RuntimeError: PyIceberg is required for analytical table storage (from "
                "ModuleNotFoundError)"
            ),
        ],
        "pyiceberg has no catalog module": [
            (
                "raised RuntimeError: PyIceberg is required for analytical table storage (from "
                "ModuleNotFoundError)"
            ),
        ],
        "a dependency of pyiceberg.catalog is missing": [
            (
                "raised RuntimeError: PyIceberg is required for analytical table storage (from "
                "ModuleNotFoundError)"
            ),
        ],
        "pyiceberg.catalog fails to import": [
            "raised ImportError: example: a broken PyIceberg installation",
        ],
        "load_catalog is missing": [
            "raised RuntimeError: PyIceberg installation does not expose load_catalog()",
        ],
        "load_catalog is None": [
            "raised RuntimeError: PyIceberg installation does not expose load_catalog()",
        ],
        "load_catalog is not callable": [
            "raised RuntimeError: PyIceberg installation does not expose load_catalog()",
        ],
        "load_catalog raises": [
            "raised ValueError: example: the catalogue refused the properties",
        ],
        "load_catalog returns None": [
            (
                "load_catalog('example', type='sql', "
                "uri='postgresql+psycopg://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3.endpoint='http://127.0.0.1:3900', "
                "s3.access-key-id='example-access-key-id', "
                "s3.secret-access-key='example-secret-access-key', s3.region='garage', "
                "s3.force-virtual-addressing='false')"
            ),
            "returned None",
            "returned what load_catalog returned: True",
        ],
    },
    "_sqlalchemy_dsn": {
        "'postgresql://example:example@127.0.0.1:5432/example'": [
            "returned 'postgresql+psycopg://example:example@127.0.0.1:5432/example'",
        ],
        "'postgresql+psycopg://example:example@127.0.0.1:5432/example'": [
            "returned 'postgresql+psycopg://example:example@127.0.0.1:5432/example'",
        ],
        "'postgresql+psycopg2://example:example@127.0.0.1:5432/example'": [
            "returned 'postgresql+psycopg2://example:example@127.0.0.1:5432/example'",
        ],
        "'postgresql+asyncpg://example@127.0.0.1/example'": [
            "returned 'postgresql+asyncpg://example@127.0.0.1/example'",
        ],
        "'postgres://example:example@127.0.0.1:5432/example'": [
            "returned 'postgres://example:example@127.0.0.1:5432/example'",
        ],
        "'POSTGRESQL://example@127.0.0.1/example'": [
            "returned 'POSTGRESQL://example@127.0.0.1/example'",
        ],
        "' postgresql://example@127.0.0.1/example'": [
            "returned ' postgresql://example@127.0.0.1/example'",
        ],
        "'postgresql://'": [
            "returned 'postgresql+psycopg://'",
        ],
        "'postgresql+psycopg://'": [
            "returned 'postgresql+psycopg://'",
        ],
        "'postgresql://example@127.0.0.1/example?options=postgresql://'": [
            "returned 'postgresql+psycopg://example@127.0.0.1/example?options=postgresql://'",
        ],
        "'postgresql:///example?host=/var/run/postgresql'": [
            "returned 'postgresql+psycopg:///example?host=/var/run/postgresql'",
        ],
        "'sqlite:///example.db'": [
            "returned 'sqlite:///example.db'",
        ],
        "'sqlite://'": [
            "returned 'sqlite://'",
        ],
        "''": [
            "returned ''",
        ],
        "None": [
            "raised AttributeError: 'NoneType' object has no attribute 'startswith'",
        ],
        "1": [
            "raised AttributeError: 'int' object has no attribute 'startswith'",
        ],
    },
    "IcebergCatalogConfig": {
        "fields": [
            "catalog_name: str = required",
            "postgres_dsn: str = required",
            "warehouse: str = required",
            "s3_endpoint: str = required",
            "s3_access_key_id: str = required",
            "s3_secret_access_key: str = required",
            "s3_region: str = 'garage'",
        ],
        "repr": [
            (
                "IcebergCatalogConfig(catalog_name='example', "
                "postgres_dsn='postgresql://example:example@127.0.0.1:5432/example', "
                "warehouse='s3://example/iceberg', s3_endpoint='http://127.0.0.1:3900', "
                "s3_access_key_id='example-access-key-id', "
                "s3_secret_access_key='example-secret-access-key', s3_region='garage')"
            ),
        ],
        "behaviour": [
            "raised FrozenInstanceError: cannot assign to field 'warehouse'",
            "returned True",
            "returned True",
            "returned True",
            (
                "raised TypeError: IcebergCatalogConfig.__init__() missing 5 required positional "
                "arguments: 'postgres_dsn', 'warehouse', 's3_endpoint', 's3_access_key_id', and "
                "'s3_secret_access_key'"
            ),
            (
                "returned IcebergCatalogConfig(catalog_name='a', postgres_dsn='b', warehouse='c', "
                "s3_endpoint='d', s3_access_key_id='e', s3_secret_access_key='f', "
                "s3_region='garage')"
            ),
            (
                "raised TypeError: IcebergCatalogConfig.__init__() takes from 7 to 8 positional "
                "arguments but 9 were given"
            ),
        ],
        "frozen": [
            "True",
        ],
    },
    "identifiers": {
        "'analytics.events'": [
            "returned ('analytics',)",
        ],
        "'warehouse.analytics.events'": [
            "returned ('warehouse', 'analytics')",
        ],
        "'a.b.c.d'": [
            "returned ('a', 'b', 'c')",
        ],
        "'a b.c d'": [
            "returned ('a b',)",
        ],
        "'ünï.côdé'": [
            "returned ('ünï',)",
        ],
        "'analytics/x.events'": [
            "returned ('analytics/x',)",
        ],
        "'events'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "''": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'.'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'..'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'.events'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'analytics.'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'analytics..events'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "' analytics.events'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'analytics.events '": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'analytics. events'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'analytics\\t.events'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'analytics.events\\n'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "'\\xa0analytics.events'": [
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
        ],
        "1": [
            "raised TypeError: Iceberg identifier must be a string",
        ],
        "None": [
            "raised TypeError: Iceberg identifier must be a string",
        ],
        "b'analytics.events'": [
            "raised TypeError: Iceberg identifier must be a string",
        ],
        "('analytics', 'events')": [
            "raised TypeError: Iceberg identifier must be a string",
        ],
    },
    "store calls": {
        "ensure_namespace": [
            "catalog.create_namespace_if_not_exists(('analytics',))",
            "returned None",
            "catalog.create_namespace_if_not_exists(('warehouse', 'analytics'))",
            "returned None",
            "catalog.create_namespace_if_not_exists(())",
            "returned None",
            "catalog.create_namespace_if_not_exists('analytics')",
            "returned None",
        ],
        "ensure_table": [
            "catalog.create_namespace_if_not_exists(('analytics',))",
            "catalog.create_table_if_not_exists('analytics.events', <schema>)",
            "returned <table analytics.events>",
            "catalog.create_namespace_if_not_exists(('analytics',))",
            "catalog.create_table_if_not_exists('analytics.events', <schema>)",
            "returned <table analytics.events>",
            "the same table: True",
            "catalog.create_namespace_if_not_exists(('warehouse', 'analytics'))",
            "catalog.create_table_if_not_exists('warehouse.analytics.events', <schema>)",
            "returned <table warehouse.analytics.events>",
            "catalog.create_namespace_if_not_exists(('analytics',))",
            "catalog.create_table_if_not_exists('analytics.other', None)",
            "returned <table analytics.other>",
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
            "raised TypeError: Iceberg identifier must be a string",
        ],
        "append": [
            "catalog.load_table('analytics.events')",
            "table.append(<arrow table>)",
            "returned None",
            "catalog.load_table('analytics.events')",
            "table.append(None)",
            "returned None",
            "catalog.load_table('analytics.missing')",
            "raised NoSuchTableError: Table does not exist: analytics.missing",
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
            "raised TypeError: Iceberg identifier must be a string",
        ],
        "contains_value": [
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('ingestion_id',))",
            "scan.to_arrow()",
            "arrow.column('ingestion_id')",
            "column.to_pylist()",
            "returned True",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('ingestion_id',))",
            "scan.to_arrow()",
            "arrow.column('ingestion_id')",
            "column.to_pylist()",
            "returned False",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('ingestion_id',))",
            "scan.to_arrow()",
            "arrow.column('ingestion_id')",
            "column.to_pylist()",
            "returned True",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('value',))",
            "scan.to_arrow()",
            "arrow.column('value')",
            "column.to_pylist()",
            "returned True",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('value',))",
            "scan.to_arrow()",
            "arrow.column('value')",
            "column.to_pylist()",
            "returned True",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('value',))",
            "scan.to_arrow()",
            "arrow.column('value')",
            "column.to_pylist()",
            "returned False",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('value',))",
            "scan.to_arrow()",
            "arrow.column('value')",
            "column.to_pylist()",
            "returned False",
        ],
        "contains_value refused": [
            "raised ValueError: field_name must not be empty",
            "raised ValueError: field_name must not be empty",
            "raised ValueError: field_name must not be empty",
            "raised ValueError: field_name must not be empty",
            "raised ValueError: field_name must not be empty",
            "raised ValueError: field_name must not be empty",
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
            "raised TypeError: Iceberg identifier must be a string",
            "raised ValueError: field_name must not be empty",
        ],
        "contains_value missing fields": [
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('missing',))",
            "scan.to_arrow()",
            "arrow.column('missing')",
            "raised ValueError: Iceberg table does not contain field: missing (from KeyError)",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=(' ingestion_id ',))",
            "scan.to_arrow()",
            "arrow.column(' ingestion_id ')",
            (
                "raised ValueError: Iceberg table does not contain field:  ingestion_id  (from "
                "KeyError)"
            ),
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('ambiguous',))",
            "scan.to_arrow()",
            "arrow.column('ambiguous')",
            "raised ValueError: Iceberg table does not contain field: ambiguous (from ValueError)",
            "catalog.load_table('analytics.events')",
            "table.scan(selected_fields=('typed',))",
            "scan.to_arrow()",
            "arrow.column('typed')",
            "raised TypeError: example: the field has an unexpected type",
            "catalog.load_table('analytics.missing')",
            "raised NoSuchTableError: Table does not exist: analytics.missing",
        ],
        "row_count": [
            "catalog.load_table('analytics.events')",
            "table.scan()",
            "scan.to_arrow()",
            "arrow.num_rows",
            "returned 3",
            "catalog.load_table('analytics.missing')",
            "raised NoSuchTableError: Table does not exist: analytics.missing",
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
            (
                "raised ValueError: Iceberg identifiers must contain non-empty namespace and table "
                "components"
            ),
            "raised TypeError: Iceberg identifier must be a string",
        ],
        "row_count num_rows=0": [
            "catalog.load_table('analytics.events')",
            "table.scan()",
            "scan.to_arrow()",
            "arrow.num_rows",
            "returned 0",
        ],
        "row_count num_rows='4'": [
            "catalog.load_table('analytics.events')",
            "table.scan()",
            "scan.to_arrow()",
            "arrow.num_rows",
            "returned 4",
        ],
        "row_count num_rows=2.9": [
            "catalog.load_table('analytics.events')",
            "table.scan()",
            "scan.to_arrow()",
            "arrow.num_rows",
            "returned 2",
        ],
        "row_count num_rows=True": [
            "catalog.load_table('analytics.events')",
            "table.scan()",
            "scan.to_arrow()",
            "arrow.num_rows",
            "returned 1",
        ],
        "row_count num_rows=None": [
            "catalog.load_table('analytics.events')",
            "table.scan()",
            "scan.to_arrow()",
            "arrow.num_rows",
            (
                "raised TypeError: int() argument must be a string, a bytes-like object or a real "
                "number, not 'NoneType'"
            ),
        ],
        "row_count num_rows='four'": [
            "catalog.load_table('analytics.events')",
            "table.scan()",
            "scan.to_arrow()",
            "arrow.num_rows",
            "raised ValueError: invalid literal for int() with base 10: 'four'",
        ],
    },
    "arrow tables": {
        "events": [
            "returned True",
            "returned False",
            "returned True",
            "returned True",
            "raised ValueError: Iceberg table does not contain field: missing (from KeyError)",
            "returned 2",
        ],
        "duplicated": [
            "raised ValueError: Iceberg table does not contain field: x (from KeyError)",
            "returned 1",
        ],
        "empty": [
            "returned False",
            "returned 0",
        ],
    },
}


SCENARIOS = scenarios(iceberg_catalog, iceberg_store)
REQUIRES = {"arrow tables": "pyarrow"}
"""Scenario groups that need a real driver: pyarrow's tables."""
CASES = [(group, case) for group, cases in FROZEN.items() for case in cases]
KEYWORDS = {
    "type": "sql",
    "uri": "postgresql+psycopg://example:example@127.0.0.1:5432/example",
    "warehouse": "s3://example/iceberg",
    "s3.endpoint": "http://127.0.0.1:3900",
    "s3.access-key-id": "example-access-key-id",
    "s3.secret-access-key": "example-secret-access-key",
    "s3.region": "garage",
    "s3.force-virtual-addressing": "false",
}
"""The keyword arguments of ``load_catalog`` for the default configuration, in order."""


@cache
def _run(group: str) -> Any:
    return SCENARIOS[group]()


def _observed(group: str) -> Any:
    driver = REQUIRES.get(group)
    if driver is not None:
        pytest.importorskip(driver)
    return _run(group)


@pytest.mark.parametrize(("group", "case"), CASES)
def test_calls_and_outcomes_are_frozen(group: str, case: str) -> None:
    assert _observed(group)[case] == FROZEN[group][case]


@pytest.mark.parametrize("group", list(FROZEN))
def test_every_case_is_frozen_in_order(group: str) -> None:
    assert list(_observed(group)) == list(FROZEN[group])


def test_every_scenario_group_is_frozen() -> None:
    assert list(SCENARIOS) == list(FROZEN)


def test_load_catalog_receives_the_frozen_keyword_arguments() -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def load_catalog(*args: Any, **kwargs: Any) -> str:
        calls.append((args, kwargs))
        return "catalog"

    with _pyiceberg(_package(), _catalog_module(load_catalog=load_catalog)):
        assert iceberg_catalog.build_catalog(_config(iceberg_catalog)) == "catalog"
    assert calls == [(("example",), KEYWORDS)]
    assert list(calls[0][1]) == list(KEYWORDS)


def test_the_stand_ins_leave_pyiceberg_as_they_found_it() -> None:
    before = {name: sys.modules.get(name) for name in _PYICEBERG}
    finders = list(sys.meta_path)
    load_catalog_errors(iceberg_catalog)
    load_catalog_arguments(iceberg_catalog)
    assert {name: sys.modules.get(name) for name in _PYICEBERG} == before
    assert sys.meta_path == finders


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
