# data-platform-lakehouse

The storage layers of the data platform: the verified mirror of the public raw registry
(Bronze), generic Silver curation, the content-addressed Parquet research archive with its
catalogue, and Apache Iceberg tables. It builds on
[`data-platform-core`](https://github.com/DiogoRibeiro7/data-platform-core) and reaches object
storage through
[`data-platform-connectors`](https://github.com/DiogoRibeiro7/data-platform-connectors); DuckDB,
pyarrow and PyIceberg are optional extras.

Accepted dataset versions are immutable. An archived table is addressed by the SHA-256 of its
bytes and is never replaced: a new vintage is a new version with its own identity. Every manifest
version stays readable (v1, v2 for generic Silver tables and v3 for partitioned ones), so existing
dataset hashes, catalogue identities, partition identities and historical artifacts remain valid.
No Parquet dataset is converted to Iceberg automatically: Iceberg is used for tables where
transactional management, schema evolution or snapshot queries give a demonstrated advantage.

The code was extracted from
[`data-platform-lab`](https://github.com/DiogoRibeiro7/data-platform-lab) without its Git history,
one pull request per area ([below](#modules)); [PROVENANCE.md](PROVENANCE.md) lists the source
commit, the original path of every file and what changed. Its design and the migration it belongs to
are described in the
[data-platform-lab architecture records](https://github.com/DiogoRibeiro7/data-platform-lab/tree/main/docs/architecture).

## Import direction

| Package | May import |
|---|---|
| `data-platform-core` | the Python standard library only |
| `data-platform-connectors` | core and DataExcept; each driver only in its own modules, as an optional extra |
| `data-platform-lakehouse` (this) | core, connectors and DataExcept; each driver only in its own modules, as an optional extra |
| `data-platform-access` | core, connectors, lakehouse |
| `data-platform-pipelines` | core, connectors, lakehouse, access |

The lakehouse never imports a higher platform package (`data_platform_access`,
`data_platform_pipelines`), the private deployment repository (`data_platform`) or the lab, and
reaches boto3 only through connectors. Package `__init__` modules import nothing, so importing a
subpackage never loads a driver, and every import is absolute.
[`tests/test_dependency_boundary.py`](tests/test_dependency_boundary.py) parses every module and
fails on any import outside these rules, including imports inside functions, under
`TYPE_CHECKING` and through `importlib`. The package holds no deployment data: no account,
project, bucket or host names.

## Extras

| Extra | Installs | Used for |
|---|---|---|
| (none) | `data-platform-core` v0.2.1, `data-platform-connectors` v0.2.1 with its `s3` extra (boto3), `DataExcept` 1.2.0 | every module imports |
| `duckdb` | `duckdb` >=2.0.1,<3.0 (locked at 2.0.1) | Silver curation and the v2 and v3 archives, which write and read Parquet through DuckDB; with `pyarrow`, the queries a Parquet export runs on the local analytical engine of `data-platform-connectors` |
| `pyarrow` | `pyarrow` >=17.0.0 (locked at 26.0.1) | verified Parquet exports of query results, and reading pinned source tables through the Parquet reader of `data-platform-connectors` |
| `iceberg` | `pyiceberg` 0.11.1 with its `pyarrow`, `s3fs` and `sql-postgres` extras, and `psycopg[binary]` >=3.2,<4.0 | Iceberg tables in the PostgreSQL-backed SQL catalogue on S3-compatible storage |

All three extras use the constraints `data-platform-lab` uses. Each module's extra is listed
with its module. The `iceberg` extra adds psycopg 3 to PyIceberg's own extras: the lab's
catalogue URI selects SQLAlchemy's psycopg 3 dialect (`postgresql+psycopg`), while PyIceberg's
`sql-postgres` extra installs psycopg2.

pip cannot resolve the `iceberg` extra on its own at the moment: connectors' `s3` extra allows
the newest boto3, while s3fs pins aiobotocore, which supports only older botocore releases, and
pip's backtracking gives up before it tries an older boto3. Poetry resolves it. With pip, add a
boto3 bound that aiobotocore accepts (today `"boto3<1.43.118"`) or install with the lock's
versions as constraints, as CI does.

DuckDB writes the archive's Parquet files (`COPY ... (FORMAT PARQUET, COMPRESSION zstd)`), so
their bytes depend on the DuckDB version. The lock keeps DuckDB 2.0.1 and pyarrow 26.0.1, the
versions in the lab's lock, and a test that freezes a Parquet digest must run only under them.
Existing identities are hashes of stored bytes and are only re-verified, so another version never
invalidates them; it would only produce new, valid vintages.

## Modules

Each area below came from its own pull request: L1 to L6 were released in 0.1.0, and L7 in
0.2.0. Version 0.3.0 adds flat XLSX curation; 0.3.1 changes only the licence; 0.4.0 adds reviewed
adapters for the Weekly Oil Bulletin workbooks and the AMECO bulk download; 0.5.0 lets a recipe
omit rows that have no value in listed columns (`omit_rows_without`).

### L1: raw mirror (Bronze)

The verified, read-only mirror of the public raw registry
([`DiogoRibeiro7/data`](https://github.com/DiogoRibeiro7/data)). An object is addressed by the
SHA-256 of its bytes (`sha256/<digest>`), resolved from a private local cache first and read
from the S3-compatible mirror only on a miss, and enters the cache only after its length and
digest are verified; a corrupt cache entry fails closed and is never replaced silently. The
inventory audit reconciles a pinned registry inventory with the mirror and never modifies it.
See [docs/raw-registry-mirror.md](docs/raw-registry-mirror.md) and
[docs/raw-mirror-inventory.md](docs/raw-mirror-inventory.md).

| Module | Contents | Extra |
|---|---|---|
| `data_platform_lakehouse.raw.mirror` | content-addressed raw objects of the public registry: `RawPin`, `RawResolver`, `RawMirror`, `verify_raw_stream` and the verified raw cache | none |
| `data_platform_lakehouse.raw.extensions` | the extension point for raw-contract resolvers: a higher layer registers the consumer contract format, and the lakehouse registers none | none |
| `data_platform_lakehouse.raw.cli` | the raw-data command and `open_registry_mirror`, with connectors' `raw-mirror-read` role | none |
| `data_platform_lakehouse.raw.inventory` | the mirror inventory and its reconciliation | none |
| `data_platform_lakehouse.raw.inventory_cli` | the inventory command | none |

The two commands run as modules (`python -m data_platform_lakehouse.raw.cli` and
`python -m data_platform_lakehouse.raw.inventory_cli`); there are no console scripts. They keep
the lab's program names, so their usage, messages, exit statuses and JSON output are the lab's,
and the lab's default cache, `~/.cache/dpl/raw`, so existing caches are reused.

### L2: archive core

| Module | Contents | Extra |
|---|---|---|
| `data_platform_lakehouse.archive.registry` | the model definitions registry and the archive's extension points | none |
| `data_platform_lakehouse.archive.catalogue` | catalogue manifests (schema version 1), `DataCatalog`, `DatasetPin`, `TableEntry`, catalogue publication and the verified curated cache | none |
| `data_platform_lakehouse.archive.models_v1` | the v1 model definitions, frozen, with their unit resolver; registered by a loader in `archive/__init__.py` | none |

A catalogue is an immutable manifest, identified by the SHA-256 of its canonical JSON bytes and
published only after every table it names is archived under the SHA-256 of its own bytes
(`catalog/v1/<sha256>.json`, `parquet/v1/<sha256>.parquet`). An article depends on one exact
catalogue and table (`DatasetPin`), never on a latest pointer. `DataCatalog` lists and searches
the catalogues in a local cache and, optionally, an archive (any `BlobStore`; S3 reads are
bounded), and loads a pinned table into the cache after checking its size and SHA-256. The
offline cache wins, and a corrupt cached file is reported, never silently replaced.

Every v1 manifest is checked against the registered model definitions. The archive registers its
own frozen v1 table (`models_v1`, 13 definitions in the `gdp-resilience` and `ons-pay` families)
on the first lookup, so importing a module registers nothing; a composition root may register
more definitions through `registry.register_definitions`, and registering the same definitions
again is a no-op.

```python
from pathlib import Path

from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_lakehouse.archive.catalogue import DataCatalog

catalog = DataCatalog(Path(".cache/research"), store=LocalBlobStore("archive"))
entry = catalog.search("weekly pay")[0]
resolved = catalog.load(entry.pin(("pay_year", "median_area_weekly_pay_gbp")))
print(resolved.path, resolved.describe()["catalog_sha256"])
```

### L3: Silver curation

Declarative curation of inventoried raw files into typed, validated, content-addressed Parquet. A
v1 recipe (JSON) declares each table: a namespaced dataset ID, the exact canonical registry paths
it reads, one input format (CSV, gzip CSV, JSON, JSON lines, Parquet, or a JSON-stat, World Bank
or SDMX-CSV response that a reviewed adapter flattens), typed columns with their nullability, a
natural grain and, optionally, the expected row count. A plan checks every table against the
pinned inventory before any data is read. Curation resolves each source through the verified raw
cache (L1), runs the quality gates in DuckDB, writes each table to `parquet/<sha256>.parquet` and
publishes the batch manifest, `manifests/<sha256>.json`, last, once every table has passed. The
manifest records the registry commit, the inventory, catalogue and recipe hashes, the DuckDB
version and each table's schema, grain, rows, sources and artifact; its SHA-256 is the batch's
identity. An existing file is reused when its bytes match and refused otherwise. See
[docs/generic-silver-curation.md](docs/generic-silver-curation.md).
Flat XLSX inputs are also supported through `xlsx-flat` with an explicit worksheet
name; the reader preserves literal cells and uses no additional dependency.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_lakehouse.curation.generic` | recipes and plans (`read_plan`, `Plan`, `Table`, `Column`), the provider adapters, the quality gates (`validate_silver_rows`), `curate` and `CurationError` | `duckdb`, imported by `curate`; `read_plan` needs none |
| `data_platform_lakehouse.curation.cli` | the curation command | none for `--plan`; `duckdb` to curate |

The command runs as a module (`python -m data_platform_lakehouse.curation.cli`); there is no
console script. It keeps the lab's program name, `data-platform-lab generic-curate`, so its usage,
messages, exit statuses and JSON output are the lab's, and the raw-data command's default cache,
`~/.cache/dpl/raw`. Parquet bytes, and with them manifest identities, depend on the DuckDB
version; the lock's, 2.0.1, reproduces the lab's.

### L4: generic v2 archive

Self-describing generic Silver batches (L3) in the research archive. A schema version 2 catalogue
manifest is the batch's curation receipt with `schema_version` 2, the receipt's SHA-256 as
`vintage_sha256`, and the licence and attribution of every source from the registry catalogue,
with metadata URLs pinned to the registry commit. Before anything is published, the batch is bound
to its trusted recipe, inventory and registry catalogue, and every Parquet file is checked against
its digest and read back in DuckDB through the curation quality gates. The catalogue is stored as
`catalog/v2/<sha256>.json` beside the v1 catalogues, shares their `parquet/v1/<sha256>.parquet`
artifacts, and is listed, searched, pinned and loaded by the same `DataCatalog`: the package
registers the version 2 parser on the first lookup. See
[docs/generic-research-archive.md](docs/generic-research-archive.md).

| Module | Contents | Extra |
|---|---|---|
| `data_platform_lakehouse.archive.generic` | schema version 2 manifests for generic Silver tables: `prepare_generic_manifest`, `from_generic` and `parse_generic_manifest`, registered by a loader in `archive/__init__.py` | `duckdb`, imported by `from_generic`; parsing needs none |
| `data_platform_lakehouse.archive.cli` | the archive command: `list`, `search`, `load` and `archive-generic` (a plan, or publication with `--apply`) on the offline cache, a local archive or the curated storage roles, and the tables through which higher layers register more operations | none; `duckdb` for `archive-generic` |

The command runs as a module (`python -m data_platform_lakehouse.archive.cli`); there is no
console script. Its options, messages, exit statuses and JSON output are the lab's, and so is its
default cache, `~/.cache/data-platform-lab/research`, so existing caches are reused. The lab's
other operations (`models`, `archive-gdp`, `archive-ons` and `resolve`) need its domain models and
article contracts: they stay with them and register through `register_report`,
`register_archive_source` and `register_catalog_query`.

### L5: partitioned v3 archive

Generic Silver tables larger than one 64 MiB archive object, split into bounded Parquet shards. A
partitioned catalogue (`catalog/v3/<sha256>.json`) holds the batch's v2 manifest and, for each
table, one non-nullable integer partition column and the ordered inventory of its shards, each
`(value, part, rows)` with its SHA-256 and size; the SHA-256 of that inventory identifies the
partition set. Staging verifies the source file, ranks its rows in a disk-backed DuckDB
workspace, writes each value's rows in ranges of `--rows-per-shard`, bisects any range whose
file exceeds the byte budget, and checks that the shards hold exactly the original rows.
Publication checks every shard and existing object before it writes, stores the shards under
the archive's `parquet/v1/<sha256>.parquet` keys and the catalogue last. `PartitionCatalog`
lists, searches and loads only the requested values of an exact catalogue and partition set,
through the same verified cache. The archive command's `list` and `search` include partitioned
tables with `--include-partitioned`. See
[docs/partitioned-research-archive.md](docs/partitioned-research-archive.md).

| Module | Contents | Extra |
|---|---|---|
| `data_platform_lakehouse.archive.partitioned` | schema version 3 manifests: `Shard`, `PartitionedEntry`, `parse_partitioned`, `prepare_partitioned`, `publish_partitioned` and `PartitionCatalog` | `duckdb`, imported by `prepare_partitioned`; parsing, publication and loads need none |
| `data_platform_lakehouse.archive.partitioned_cli` | the partitioned-data command: `archive` (a plan, or publication with `--apply`), `list`, `search` and `load` | none; `duckdb` for `archive` |

The command runs as a module (`python -m data_platform_lakehouse.archive.partitioned_cli`); there
is no console script. It keeps the lab's program name, `data-platform-lab partitioned-data`, so its
usage, messages, exit statuses and JSON output are the lab's, and the archive command's default
cache, `~/.cache/data-platform-lab/research`. Shard bytes, and with them partition-set and
catalogue identities, depend on the DuckDB version; the lock's, 2.0.1, reproduces the lab's.
`tests/test_archive_s3_live.py` publishes and loads both archives over a disposable
S3-compatible service, such as a local MinIO; it runs only with `DPL_LAKEHOUSE_S3_LIVE=1` and
`DPL_LAKEHOUSE_S3_ENDPOINT`.

### L6: Iceberg

The lab's Iceberg layer, copied byte-for-byte: PyIceberg's SQL catalogue on PostgreSQL with the
warehouse on S3-compatible storage, and a store that creates namespaces and tables idempotently,
appends Arrow tables, counts rows and looks up values.
[docs/iceberg-analytical-tables.md](docs/iceberg-analytical-tables.md) describes both. The lab's
smoke command (`iceberg/cli.py`) stays in the lab with its local defaults;
`tests/test_iceberg_integration.py` takes its steps offline, with a SQLite catalogue, and the
[Iceberg integration workflow](.github/workflows/iceberg-integration.yml) runs them against
disposable PostgreSQL and Garage containers. That live test runs only with its opt-in,
`DPL_ICEBERG_LIVE=1`.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_lakehouse.iceberg.catalog` | `IcebergCatalogConfig` and `build_catalog`: the PyIceberg SQL catalogue on PostgreSQL with S3-compatible storage; PyIceberg is imported only when `build_catalog` runs | `iceberg` |
| `data_platform_lakehouse.iceberg.store` | `IcebergTableStore`: namespaces, tables, appends, row counts and value lookups, on any catalogue with PyIceberg's methods | none |

### L7: export and pinned source

Query results to verified Parquet, and source tables pinned to an exact catalogue version for
publication; both need `data-platform-connectors` v0.2.0. `export_parquet` runs one `SELECT` on an
analytical engine (`AnalyticalEngine` of connectors: local DuckDB or MotherDuck), writes the result
to a temporary `.<name>.partial` file beside the target, reads it back and compares its schema and
canonical content SHA-256 with the result in memory; only then is the file renamed into place, so
a reader never sees a partial or unverified file, and an existing file is never overwritten.
`source_from_catalog` resolves exact catalogue and Parquet pins through `DataCatalog` (L2), from
the verified cache or, with the `r2` backend, from the curated archive with the `curated-read`
role, and reads the table in its contract's column order with connectors' `read_parquet_rows`.
`resolve_pinned_source` raises a catalogue's refusal as a `PublicationError` with the same message.
The provider commands of connectors take both functions by injection (`install_source_resolver`
and `install_parquet_exporter`), so they never import the lakehouse; a composition root, such as
the lab's entry point, installs them.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_lakehouse.parquet.export` | `export_parquet`, its `ParquetExport` report and `ExportError` (a `PublicationError`) | `pyarrow`, imported by `export_parquet`; `duckdb` as well for connectors' local engine |
| `data_platform_lakehouse.archive.source` | `source_from_catalog` and `resolve_pinned_source`; core's table contract (`SourceTable`, `canonical_sha256`) and connectors' `read_parquet_rows`, re-exported | `pyarrow`, imported by `read_parquet_rows` when a table is read; resolving pins needs none |

The bytes of an exported file depend on the pyarrow version that writes it, and its content
SHA-256 does not: it is a hash of the logical rows, independent of their order and of each
driver's value types.

## Installation

Releases are annotated Git tags `vX.Y.Z` on `main`; there is no PyPI release
([ADR 0002](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0002-package-distribution.md)).
Depend on a tag, and your lockfile records the resolved commit. The package depends on
`data-platform-core` and `data-platform-connectors` by Git tag as well, so installing it needs Git
and access to GitHub, and a project that also depends on core or connectors must pin the same tags.

Poetry:

```toml
[tool.poetry.dependencies]
data-platform-lakehouse = { git = "https://github.com/DiogoRibeiro7/data-platform-lakehouse.git", tag = "v0.5.0" }
# or, with drivers as extras (any of duckdb, pyarrow, iceberg):
# data-platform-lakehouse = { git = "https://github.com/DiogoRibeiro7/data-platform-lakehouse.git", tag = "v0.5.0", extras = ["duckdb"] }
```

pip:

```sh
pip install "data-platform-lakehouse @ git+https://github.com/DiogoRibeiro7/data-platform-lakehouse.git@v0.5.0"
pip install "data-platform-lakehouse[duckdb,iceberg] @ git+https://github.com/DiogoRibeiro7/data-platform-lakehouse.git@v0.5.0"
```

Python 3.11 to 3.14.

## Compatibility with data-platform-lab

The modules are copied, not rewritten: their imports point at `data_platform_core`,
`data_platform_connectors` and this package, so the lab can turn each original module into a
re-export
([ADR 0004](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0004-compatibility-layer.md)).
Each pull request freezes the outputs of the lab's own code at the source commit (object keys,
cache paths, manifest bytes and identities, reports and command output) in its own
`tests/test_lab_compatibility_<area>.py`. `DiogoRibeiro7/data`, the public registry, stays
verbatim wherever it appears, because it is hashed into identities and outputs.

## Development

```sh
poetry sync --all-extras
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy src tests
poetry run pytest -q
```

No test needs credentials, network access or a running service. CI runs the checks on Python
3.11 to 3.14 on Linux and on Windows at both ends of that range, builds the wheel and sdist, and
imports every module from the wheel in a clean environment, once without extras and once with
each of `duckdb`, `pyarrow` and `iceberg`. A gitleaks scan checks every change for secrets.

## Licence

[PolyForm Noncommercial License 1.0.0](LICENSE), since 2026-12-10. Any noncommercial use is
permitted, including personal research and use by educational, public research and government
institutions. Commercial use needs a separate licence from the copyright holder
([DiogoRibeiro7](https://github.com/DiogoRibeiro7)).

Releases up to and including `v0.3.0` were published under the MIT License, carried over from
`data-platform-lab`, and remain available under it.
