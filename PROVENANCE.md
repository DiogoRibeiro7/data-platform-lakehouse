# Provenance

This repository starts with a fresh history
([ADR 0003](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0003-extraction-without-history-rewrite.md)).
Every extracted file comes from one commit of the source repository, whose full history stays
there unmodified.

- Source repository: <https://github.com/DiogoRibeiro7/data-platform-lab>
- Source commit: `d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (`main`, "Merge pull request #180
  from DiogoRibeiro7/refactor/parquet-row-reader", 2026-12-07)
- Licence: MIT, with the source repository's copyright notice ([LICENSE](LICENSE))
- Depends on: `data-platform-core` `v0.2.0` and `data-platform-connectors` `v0.1.0` (with its
  `s3` extra), which requires the same core tag. `data-platform-connectors` v0.2.0 is needed
  only by L7.

Treatments:

- **copied** - the file is byte-for-byte the original except on import lines, where
  `data_platform_lab` modules became the `data_platform_core`, `data_platform_connectors` or
  `data_platform_lakehouse` module that the pull request's section lists, and Ruff's import
  sorting regrouped them (core and connectors are third-party packages here);
- **slice** - the named definitions are copied byte-for-byte from the original, in their original
  order; the differences are listed;
- **adapted** - derived from the original, with the changes described;
- **new** - written for this repository;
- **planned** - not here yet: the pull request named in the section brings it.

The modules arrive in one pull request per area. Each section below belongs to one pull request,
which replaces its own "planned" rows with what it did and adds its import mapping, tests and
documents; no pull request edits another's section. Paths on the right are relative to the source
repository.

## L0: scaffold

### Repository files

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `LICENSE` | `LICENSE` | copied unchanged (bootstrap commit) |
| `.gitignore` | - | bootstrap commit, unchanged |
| `README.md` | - | new (the bootstrap commit's two paragraphs, rewritten): purpose, principles, import direction, extras, one module subsection per planned pull request |
| `CHANGELOG.md` | - | new: an empty `[Unreleased]` section with one marker per planned pull request |
| `PROVENANCE.md` | - | new: this file, with one section per planned pull request |
| `pyproject.toml` | `python/pyproject.toml` | adapted: the same Poetry, pytest, Ruff and mypy settings, Python range and `DataExcept`, `pytest`, `ruff` and `mypy` constraints; new name, and the core and connectors dependencies by Git tag. The drivers are optional extras with the lab's constraints: `duckdb` (`>=2.0.1,<3.0`, in the lab's `analytics`, `serving` and `motherduck` extras) as the `duckdb` extra, and `pyiceberg` (`0.11.1` with its `pyarrow`, `s3fs` and `sql-postgres` extras, a required dependency in the lab) with `psycopg` (`>=3.2,<4.0` with `binary`, a required dependency in the lab) as the `iceberg` extra, because the lab's Iceberg catalogue URI selects SQLAlchemy's psycopg 3 dialect and pyiceberg's `sql-postgres` extra installs psycopg2; `pyarrow` as the `pyarrow` extra, which the lab gets through pyiceberg's `pyarrow` extra, so its constraint is the `>=17.0.0` that extra requires, as in connectors |
| `poetry.lock` | - | new; DuckDB 2.0.1, pyarrow 26.0.1 and PyIceberg 0.11.1, the versions in the lab's `python/poetry.lock` |
| `.github/workflows/ci.yml` | - | new, after `data-platform-connectors`' (checks on Python 3.11 to 3.14, Linux and Windows; a clean wheel install without extras and with each of `duckdb`, `pyarrow` and `iceberg`, the last with the lock's versions as pip constraints), with one section per planned pull request in the import check |
| `.github/workflows/secret-scan.yml` | `.github/workflows/secret-scan.yml` | adapted, identical to `data-platform-connectors`': pinned, checksum-verified gitleaks over the commits of each change |
| `.gitleaks.toml` | `.gitleaks.toml` | adapted: default rules only, as in `data-platform-core` and `data-platform-connectors`; the lab's allowlist covers `.env` templates, which this repository does not have |

### Package: `src/data_platform_lakehouse`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `__init__.py` | - | new: package docstring (which lists the subpackages) and `__version__` |
| `py.typed` | - | new: PEP 561 marker |
| `raw/__init__.py`, `archive/__init__.py`, `curation/__init__.py`, `iceberg/__init__.py`, `parquet/__init__.py` | - | new: a one-line docstring each, nothing else (the lab's `research`, `curation` and `iceberg` package `__init__` files hold lab modules and stay in the lab) |

### Tests: `tests`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `test_dependency_boundary.py` | - | new, after `data-platform-connectors`': the standard library, core, connectors and DataExcept everywhere; each driver only in the modules of its extra (`OPTIONAL_IMPORTS`, keyed by module, with one section per planned pull request); boto3 only through connectors; the lab, the higher layers, the deployment package and relative imports refused; package `__init__` modules import nothing (`INIT_IMPORTS` holds the planned exceptions of `archive/__init__.py`) |
| `test_package.py` | - | new, after `data-platform-connectors`': version, the core, connectors and DataExcept requirements, the core pin agreeing with the one connectors requires, the three extras' requirement strings, the locked DuckDB, pyarrow and PyIceberg versions, every module imports, with no driver loaded and with none installed |

## L1: raw mirror (Bronze)

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/raw/mirror.py` | `python/src/data_platform_lab/research/raw.py` | planned |
| `src/data_platform_lakehouse/raw/extensions.py` | `python/src/data_platform_lab/research/raw_extensions.py` | planned |
| `src/data_platform_lakehouse/raw/cli.py` | `python/src/data_platform_lab/research/raw_cli.py` | planned |
| `src/data_platform_lakehouse/raw/inventory.py` | `python/src/data_platform_lab/research/inventory.py` | planned |
| `src/data_platform_lakehouse/raw/inventory_cli.py` | `python/src/data_platform_lab/research/inventory_cli.py` | planned |
| tests | `python/tests/test_raw_resolver.py`, `python/tests/test_raw_inventory.py`, the `raw_extensions` part of `python/tests/test_research_registry.py` | planned |
| documents | `docs/raw-registry-mirror.md`, `docs/raw-mirror-inventory.md` | planned |

## L2: archive core

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/archive/registry.py` | `python/src/data_platform_lab/research/registry.py` | planned |
| `src/data_platform_lakehouse/archive/catalogue.py` | `python/src/data_platform_lab/research/catalog.py` | planned |
| `src/data_platform_lakehouse/archive/models_v1.py` | `python/src/data_platform_lab/research/definitions.py` | planned: the v1 definitions frozen as literals and the unit resolver |
| `src/data_platform_lakehouse/archive/__init__.py` | `python/src/data_platform_lab/__init__.py` | planned: the model-definitions loader |
| tests | `python/tests/test_research_registry.py`, and new v1 catalogue tests | planned |

## L3: Silver curation

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/curation/generic.py` | `python/src/data_platform_lab/curation/generic.py` | planned |
| `src/data_platform_lakehouse/curation/cli.py` | `python/src/data_platform_lab/curation/generic_cli.py` | planned |
| tests | `python/tests/test_generic_curation.py`, `python/tests/test_generic_adapters.py` | planned |
| documents and fixtures | `docs/generic-silver-curation.md`, `configs/generic-silver-pilot.json` | planned |

## L4: generic v2 archive

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/archive/generic.py` | `python/src/data_platform_lab/research/generic_archive.py` | planned |
| `src/data_platform_lakehouse/archive/cli.py` | `python/src/data_platform_lab/research/cli.py` | planned |
| `src/data_platform_lakehouse/archive/__init__.py` | `python/src/data_platform_lab/__init__.py` | planned: the manifest-parser loader |
| tests | `python/tests/test_generic_archive.py` | planned |
| documents | `docs/generic-research-archive.md` | planned |

## L5: partitioned v3 archive

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/archive/partitioned.py` | `python/src/data_platform_lab/research/partitioned.py` | planned |
| `src/data_platform_lakehouse/archive/partitioned_cli.py` | `python/src/data_platform_lab/research/partitioned_cli.py` | planned |
| tests | `python/tests/test_partitioned_archive.py`, `python/tests/test_research_catalog_s3_live.py` | planned |
| documents | `docs/partitioned-research-archive.md` | planned |

## L6: Iceberg

Neither module imports a lab module, so no import line changed: both are the lab's files
byte-for-byte (the same Git blobs, `820ecba` and `fab4dd3`). `git diff d8ad4d5 3c77d31` is empty
for every source file of this section.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/iceberg/catalog.py` | `python/src/data_platform_lab/iceberg/catalog.py` | copied byte-for-byte. Unchanged, as the compatibility test checks: `IcebergCatalogConfig` with its `s3_region` default `"garage"` (line 20), `_sqlalchemy_dsn` (lines 23-29), the import of `pyiceberg.catalog` on first use through the module global `import_module` (lines 6 and 35), both `RuntimeError` messages (lines 37 and 41) and the arguments of `load_catalog`, in order (lines 43-55). The docstrings' "local platform" and "local Iceberg catalog" (lines 1 and 12) are kept: they name no resource |
| `src/data_platform_lakehouse/iceberg/store.py` | `python/src/data_platform_lab/iceberg/store.py` | copied byte-for-byte. Unchanged: the `Catalog` protocol (lines 10-17), the identifier check and its `TypeError` and `ValueError` messages (lines 26-39), the calls each method makes on the catalogue and the `contains_value` messages (lines 66 and 73). The `contains_value` docstring's "local recovery demo" (line 61), the lab's recovery drill, is kept |
| `src/data_platform_lakehouse/iceberg/__init__.py` | - | unchanged from L0: a docstring only |
| stays in the lab | `python/src/data_platform_lab/iceberg/cli.py`, `python/src/data_platform_lab/iceberg/__init__.py` | `cli.py` is the lab's smoke command (`data-platform-lab iceberg`), and its defaults are the lab's compose services: a DSN with the lab's database credentials (line 12), a warehouse in the lab's local bucket (line 23) and the lab's local Garage endpoint (line 27). `__init__.py` re-exports `IcebergCatalogConfig`, `IcebergTableStore` and `build_catalog` for `cli.py` and the lab's recovery drill (`recovery/cli.py:11`, `recovery/pipeline.py:14`) |
| `tests/test_iceberg_store.py` | `python/tests/test_iceberg_store.py` | copied: the one import line (9) imports `IcebergTableStore` from `data_platform_lakehouse.iceberg.store` instead of the lab's package. Its fixtures were already neutral (`analytics.events`, `events:0:7`) |
| `tests/test_iceberg_integration.py` | `python/src/data_platform_lab/iceberg/cli.py` | new, after the lab's smoke command (lines 32-85), which has no test of its own: the same namespace, schema and record through `build_catalog` and `IcebergTableStore`, then a repeated `ensure_table`, a second append, value lookups, the catalogue's table listing and the metadata file in the warehouse. It runs offline, with PyIceberg's SQL catalogue in SQLite and a local warehouse, whenever PyIceberg is installed; against live services only with `DPL_ICEBERG_LIVE=1`, reading the settings the smoke command reads (`DPL_POSTGRES_DSN`, `DPL_ICEBERG_WAREHOUSE`, `DPL_S3_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`) without its lab defaults. Each run creates a table with a new name |
| `tests/test_lab_compatibility_iceberg.py` | - | new: byte-equality with the lab. The scenario code in the file (pasted verbatim) was run against the lab's modules at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen in 87 cases: the arguments `load_catalog` receives from a stand-in `pyiceberg.catalog` module in `sys.modules` for 19 configurations (14 DSNs through the `_sqlalchemy_dsn` rewrite, the default and an explicit region, empty and unchecked values), the errors when PyIceberg, its catalog module, a dependency or `load_catalog` is missing or broken, `_sqlalchemy_dsn` itself, the `IcebergCatalogConfig` fields, defaults, `repr` and frozen behaviour, the namespace of 23 identifiers, every call `IcebergTableStore` makes on a recording catalogue with each outcome and error, and `contains_value` and `row_count` on real pyarrow tables. A separate test spells out the keyword arguments for the default configuration. All names are neutral and the keys fake |
| `docs/iceberg-analytical-tables.md` | `docs/iceberg-analytical-tables.md` | adapted. Line 3, which introduced the layer as the lab's "Milestone 3 Phase 4", now names the module. In the diagram, `PostgreSQL 18.6` is `PostgreSQL` and `Garage` is `Object storage`, because the module is tied to neither. Lines 18 and 51 are kept. Dropped: "Local smoke" (lines 20-38: the lab's compose services, Garage bootstrap, development credentials and smoke command) and "Catalog and warehouse" (lines 40-49: the smoke command's defaults, which name the lab's bucket and endpoint). New: "Building the catalog" (the configuration, the arguments passed to PyIceberg and the store's operations) and "Integration test" (the test, its settings and the workflow). "Scope" (line 55) is reworded without the lab's phase and its JavaScript code, and adds that no archive dataset is converted to Iceberg automatically |
| `.github/workflows/iceberg-integration.yml` | `.github/workflows/iceberg-integration.yml` | adapted. The lab's job starts PostgreSQL and Garage from its `compose.yaml` and `infra/garage/bootstrap.sh` (lines 31-35), runs the smoke command (line 58) and lists the `iceberg%` tables with `psql` (lines 60-63). Here PostgreSQL is a service container and Garage a container that a step starts, because a service container cannot be given Garage's configuration file and server arguments; both use the lab's images (`postgres:18.6`, `dxflrs/garage:v2.3.0`), pinned by digest. The bucket, database, user and catalogue are `example`; Garage's access key, secret key, RPC secret and admin tokens are generated and masked for each run, instead of the lab's fixed development values. The job installs the lock with Poetry and the `iceberg` extra, runs `tests/test_iceberg_integration.py` with `DPL_ICEBERG_LIVE=1`, then lists the catalogue tables and the `iceberg_tables` rows. Added: `permissions: contents: read`, concurrency, a timeout and `persist-credentials: false`. No repository secrets |
| `.github/workflows/ci.yml` | - | the L6 section of the wheel import check, new: without PyIceberg, `build_catalog` raises the lab's `RuntimeError` from `ModuleNotFoundError`; with the `iceberg` extra, PyIceberg's SQL catalogue in SQLite with a local warehouse accepts the arguments `build_catalog` passes and the store round-trips a record |

## L7: export and pinned source

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/parquet/export.py` | `python/src/data_platform_lab/analytical/export.py` | planned |
| `src/data_platform_lakehouse/archive/source.py` | `python/src/data_platform_lab/publishing/source.py` | planned |
| tests | `python/tests/test_analytical_engine.py`, `python/tests/test_publishing_layers.py` | planned |
