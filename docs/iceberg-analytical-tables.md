# Iceberg analytical tables

`data_platform_lakehouse.iceberg` is an analytical table layer that sits beside the platform's object storage and operational run metadata without changing either boundary.

## Architecture

```mermaid
flowchart LR
    W[Python analytical workflow] --> I[IcebergTableStore]
    I --> P[PyIceberg]
    P --> C[SQL catalog]
    C --> PG[(PostgreSQL)]
    P --> F[Iceberg FileIO]
    F --> S3[S3-compatible API]
    S3 --> G[(Object storage)]
```

PostgreSQL contains Iceberg catalog state. Table data, manifests, and Iceberg metadata files live under the S3 warehouse. The analytical data path therefore does not store bulk data in PostgreSQL.

## Building the catalog

`build_catalog` loads PyIceberg (the `iceberg` extra) only when it is called and passes an `IcebergCatalogConfig` to `pyiceberg.catalog.load_catalog`:

```python
from data_platform_lakehouse.iceberg.catalog import IcebergCatalogConfig, build_catalog
from data_platform_lakehouse.iceberg.store import IcebergTableStore

catalog = build_catalog(
    IcebergCatalogConfig(
        catalog_name="example",
        postgres_dsn="postgresql://example:example@127.0.0.1:5432/example",
        warehouse="s3://example/iceberg",
        s3_endpoint="http://127.0.0.1:3900",
        s3_access_key_id="...",
        s3_secret_access_key="...",
    )
)
store = IcebergTableStore(catalog)
```

The catalog is PyIceberg's SQL catalog (`type="sql"`). A `postgresql://` DSN is rewritten to `postgresql+psycopg://`, which selects SQLAlchemy's psycopg 3 dialect; other DSNs are passed unchanged. The S3 settings become PyIceberg's `s3.endpoint`, `s3.access-key-id`, `s3.secret-access-key` and `s3.region` properties (the region defaults to `garage`), and `s3.force-virtual-addressing` is always `false`, so buckets are addressed by path.

`IcebergTableStore` creates namespaces and tables idempotently, appends Arrow tables, counts rows and checks whether a column contains a value. Table identifiers must have a non-empty namespace and table name (`analytics.events`, `warehouse.analytics.events`). The value check scans the whole column: it is a simple reconciliation primitive, not a substitute for an index or a merge-on-read strategy.

The SQL catalog and S3 warehouse are independently replaceable infrastructure choices. Production deployments can point the same application boundary at another PostgreSQL-compatible catalog database and an S3 endpoint with real credentials.

## Integration test

`tests/test_iceberg_integration.py` creates a table with three columns (`event_id`, `event_time`, `value`), appends Arrow records, scans them back and checks the reconciliation lookup. It runs offline against a SQLite catalog and a local warehouse whenever the `iceberg` extra is installed. Against live services it runs only with `DPL_ICEBERG_LIVE=1` and these settings, which have no defaults:

| Setting | Meaning |
|---|---|
| `DPL_POSTGRES_DSN` | the catalog database |
| `DPL_ICEBERG_WAREHOUSE` | the warehouse, for example `s3://example/iceberg` |
| `DPL_S3_ENDPOINT_URL` | the S3 API |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | the S3 credentials |
| `AWS_DEFAULT_REGION` | optional; the S3 region, `garage` when unset |

The [Iceberg integration workflow](../.github/workflows/iceberg-integration.yml) runs it with a disposable PostgreSQL 18.6 container as the catalog database and a single-node Garage v2.3.0 container as the warehouse, then lists the catalog's tables in PostgreSQL. Every name is a neutral example and the Garage keys are generated for each run.

## Scope

The lakehouse uses PyIceberg, the mature native Iceberg library, for the Iceberg contract, and does not add a second Iceberg implementation with weaker ecosystem support. No Parquet dataset of the research archive is converted to Iceberg automatically.
