"""An Iceberg round trip through PyIceberg's SQL catalogue, offline and against live services.

data-platform-lab checks its Iceberg boundary with a smoke command (``data-platform-lab
iceberg``, its ``iceberg/cli.py``), which stays in the lab because its defaults are the lab's
local services; the lab's Iceberg integration workflow runs that command against PostgreSQL and
Garage. These tests take the smoke's steps through ``build_catalog`` and ``IcebergTableStore``
(a table in the ``analytics`` namespace with the smoke's schema, one appended Arrow record, a
scan that must see it) and add a second append and the reconciliation lookup:

* offline, with the SQL catalogue in a SQLite file and a local warehouse, whenever the
  ``iceberg`` extra is installed;
* live, against a PostgreSQL catalogue database and an S3-compatible warehouse, only with the
  explicit opt-in ``DPL_ICEBERG_LIVE=1``. ``.github/workflows/iceberg-integration.yml`` runs it
  with disposable PostgreSQL and Garage containers. The settings have the names the lab's smoke
  command reads (``DPL_POSTGRES_DSN``, ``DPL_ICEBERG_WAREHOUSE``, ``DPL_S3_ENDPOINT_URL``,
  ``AWS_ACCESS_KEY_ID``, ``AWS_SECRET_ACCESS_KEY`` and, optionally, ``AWS_DEFAULT_REGION``) but
  no defaults: each run creates a table with a new name and leaves it in place.
"""

from __future__ import annotations

import dataclasses
import os
import uuid
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Any

import pytest

from data_platform_lakehouse.iceberg.catalog import IcebergCatalogConfig, build_catalog
from data_platform_lakehouse.iceberg.store import IcebergTableStore

NAMESPACE = "analytics"
LIVE = os.environ.get("DPL_ICEBERG_LIVE") == "1"
SETTINGS = (
    "DPL_POSTGRES_DSN",
    "DPL_ICEBERG_WAREHOUSE",
    "DPL_S3_ENDPOINT_URL",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
)
"""The settings the live test requires, in the order of the configuration's fields."""


def _round_trip(catalog: Any) -> str:
    """Run the smoke's steps and more on a new table; return its metadata location."""
    pa = import_module("pyarrow")
    store = IcebergTableStore(catalog)
    name = f"events_smoke_{uuid.uuid4().hex[:12]}"
    identifier = f"{NAMESPACE}.{name}"
    schema = pa.schema(
        [
            ("event_id", pa.string()),
            ("event_time", pa.timestamp("us", tz="UTC")),
            ("value", pa.float64()),
        ]
    )

    def batch(event_id: str, value: float) -> Any:
        row = {"event_id": event_id, "event_time": datetime(2026, 9, 1, tzinfo=UTC), "value": value}
        return pa.Table.from_pylist([row], schema=schema)

    first = store.ensure_table(identifier, schema)
    second = store.ensure_table(identifier, schema)
    assert second.metadata_location == first.metadata_location
    assert (NAMESPACE, name) in catalog.list_tables(NAMESPACE)
    assert store.row_count(identifier) == 0

    store.append(identifier, batch("smoke-1", 1.0))
    assert store.row_count(identifier) == 1
    assert store.contains_value(identifier, "event_id", "smoke-1")
    assert not store.contains_value(identifier, "event_id", "smoke-2")

    store.append(identifier, batch("smoke-2", 2.0))
    assert store.row_count(identifier) == 2
    assert store.contains_value(identifier, "event_id", "smoke-2")
    assert store.contains_value(identifier, "value", 2.0)

    table = catalog.load_table(identifier)
    assert table.metadata_location != first.metadata_location
    assert table.io.new_input(table.metadata_location).exists()
    return str(table.metadata_location)


def test_round_trip_offline_with_a_sqlite_catalogue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The real PyIceberg accepts the arguments ``build_catalog`` passes, without a service."""
    pytest.importorskip("pyiceberg.catalog.sql")
    # PyIceberg reads file:// URIs as POSIX paths, so on Windows the warehouse is relative.
    monkeypatch.chdir(tmp_path)
    warehouse = "warehouse" if os.name == "nt" else (tmp_path / "warehouse").as_uri()
    config = IcebergCatalogConfig(
        catalog_name="example",
        postgres_dsn="sqlite:///catalogue.db",
        warehouse=warehouse,
        s3_endpoint="http://127.0.0.1:9",
        s3_access_key_id="example-access-key-id",
        s3_secret_access_key="example-secret-access-key",
    )
    location = _round_trip(build_catalog(config))
    assert location.startswith(f"{warehouse}/{NAMESPACE}/events_smoke_")
    assert any((tmp_path / "warehouse").rglob("*.metadata.json"))
    assert any((tmp_path / "warehouse").rglob("*.parquet"))


@pytest.mark.skipif(
    not LIVE,
    reason="Requires disposable PostgreSQL and S3-compatible services and DPL_ICEBERG_LIVE=1.",
)
def test_round_trip_against_postgresql_and_s3() -> None:
    missing = [name for name in SETTINGS if not os.environ.get(name)]
    if missing:
        pytest.fail(f"DPL_ICEBERG_LIVE=1 needs {', '.join(missing)}")
    config = IcebergCatalogConfig("example", *(os.environ[name] for name in SETTINGS))
    region = os.environ.get("AWS_DEFAULT_REGION")
    if region:
        config = dataclasses.replace(config, s3_region=region)
    location = _round_trip(build_catalog(config))
    assert location.startswith(f"{config.warehouse.rstrip('/')}/{NAMESPACE}/events_smoke_")
