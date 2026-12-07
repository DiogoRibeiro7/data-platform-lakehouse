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

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/iceberg/catalog.py` | `python/src/data_platform_lab/iceberg/catalog.py` | planned |
| `src/data_platform_lakehouse/iceberg/store.py` | `python/src/data_platform_lab/iceberg/store.py` | planned |
| tests | `python/tests/test_iceberg_store.py` | planned |
| documents | `docs/iceberg-analytical-tables.md` | planned |

## L7: export and pinned source

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/parquet/export.py` | `python/src/data_platform_lab/analytical/export.py` | planned |
| `src/data_platform_lakehouse/archive/source.py` | `python/src/data_platform_lab/publishing/source.py` | planned |
| tests | `python/tests/test_analytical_engine.py`, `python/tests/test_publishing_layers.py` | planned |
