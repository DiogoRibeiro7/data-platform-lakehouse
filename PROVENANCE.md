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

The files were copied from the lab's `main` at `3c77d31` ("Merge pull request #183"). The lab
files they come from (`research/registry.py`, `research/catalog.py`, `research/definitions.py`,
`python/tests/test_research_registry.py` and `python/tests/test_research_catalog.py`) are
identical there and at the source commit: between the two, only the lab root `__init__.py`
changed, by the 7 lines of its TiDB default, which nothing here uses. Line numbers on the right
are the lab's.

Import mapping:

| Lab module | Here |
|---|---|
| `data_platform_lab.config.extensions` (`ExtensionPoint`, `RegistryError`) | `data_platform_core.config.extensions` |
| `data_platform_lab.storage` for `BlobStore` | `data_platform_core.storage.store` |
| `data_platform_lab.storage` for `LocalBlobStore` | `data_platform_connectors.object_storage.local` |
| `data_platform_lab.storage` for `S3BlobStore` | `data_platform_connectors.object_storage.s3` |
| `data_platform_lab.research.registry` | `data_platform_lakehouse.archive.registry` |
| `data_platform_lab.research.catalog` | `data_platform_lakehouse.archive.catalogue` |
| `data_platform_lab.research.definitions` for `DEFINITIONS`, `Definition`, `unit` and `register` | `data_platform_lakehouse.archive.models_v1` |

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/archive/registry.py` | `python/src/data_platform_lab/research/registry.py` | copied: the two import lines (19-20) name `data_platform_core.config.extensions` (lines 20-21 here). The module docstring's lines 6-7, which named the lab's `config.extensions` module and said the lab package root adds the loaders, are reworded (lines 6-8 here): core's module, this package's loader of the frozen v1 definitions, and a composition root for the other loaders. `MODELS`, `MANIFEST_PARSERS`, `COMMANDS` and the registry state `_lock`, `_definitions` and `_units` (which tests patch), and every message, are unchanged |
| `src/data_platform_lakehouse/archive/catalogue.py` | `python/src/data_platform_lab/research/catalog.py` | copied: the three import lines (21-23) are lines 21-26 here: `LocalBlobStore` from `data_platform_connectors.object_storage.local`, `S3BlobStore` from `data_platform_connectors.object_storage.s3` and `BlobStore` from `data_platform_core.storage.store` (the lab imported all three from its `storage` package), and `registry`, `Definition`, `RegistryError` and `columns` from `data_platform_lakehouse.archive.registry`; Ruff grouped connectors and core before this package. The rest is byte-for-byte: the canonical encoding, `CATALOG_PREFIX` (`catalog/v1`), `GENERIC_CATALOG_PREFIX` (`catalog/v2`), `ARTIFACT_PREFIX` (`parquet/v1`), the byte and count budgets, the `publish_catalogue` report keys and their order, the `.research-` temporary-file prefix (line 474), the module globals `_read` and `_MANIFEST_PARSERS` (which tests patch) and every message. Kept deliberately: the v1 family names `gdp-resilience` and `ons-pay` (lines 141 and 338), which name the frozen v1 models, and `DiogoRibeiro7/data` (line 195), the public registry, which every `describe()` reports |
| `src/data_platform_lakehouse/archive/models_v1.py` | `python/src/data_platform_lab/research/definitions.py` | slice and new. `_UNITS` and `unit` (lines 136-185) and `register` (lines 213-215) are byte-for-byte. `DEFINITIONS` is the value of lines 64-134 at the source commit, written out as literals in the same order, with keyword arguments: the lab builds it with `_gdp_gold`, `_gdp_silver` and `_ons` (lines 19-61) from `curation.gdp_silver` (`EUROSTAT_COLUMNS`, `EUROSTAT_KEY`, `WORLD_BANK_COLUMNS`, `WORLD_BANK_KEY`), `curation.gdp_silver_decode` (`A10`, `A64`, `CWON`, `WDI`) and `serving.gdp_postgres` (`TABLES`), domain code that stays in the lab. The two registry imports (lines 12-13) name `data_platform_lakehouse.archive.registry`; `Definition` is re-exported as in the lab. New: the module docstring. Left out: the domain imports (lines 5-11 and 14), `ONS` and the builders (lines 16-61), `columns` and `describe_models` (lines 188-210), which the lab's `adapters_cli` and tests use, and the import-time `register()` (line 218): the package's loader registers the definitions on the first lookup. The 13 definitions keep their Gold relations (`dpl_gdp_v1.*`, `public.ons_pay_*`) and the source dataset IDs of the public registry, because `describe()` reports them and every v1 manifest is checked against them |
| `src/data_platform_lakehouse/archive/__init__.py` | `python/src/data_platform_lab/__init__.py` | adapted: the L0 docstring gains a paragraph after the root's comment (lines 20-24); `_register_model_definitions` (lines 27-31) imports `models_v1` instead of `research.definitions`, and is added to `MODELS` as in line 56. Both imports name their module in full (`import data_platform_lakehouse.archive.registry as _registry`), so the boundary test's `INIT_IMPORTS` allows exactly these two modules. The root's other loaders (lines 34-53 and 57-59: the generic manifest parser, which L4 adds here, and the research and raw commands, which stay in the lab) and its TiDB default are not taken |
| `tests/test_archive_registry.py` | `python/tests/test_research_registry.py` | slice and adapted: lines 62-83 (`_imports`, `_run`) and 86-218, with the imports rewritten. `_FORBIDDEN` (lines 43-59) lists this package's modules, `archive/models_v1.py` among them (it must not import curation code). `test_first_lookup_registers_what_importing_the_catalogue_used_to` (lines 105-127) imports `archive.catalogue`, checks that `models_v1` is imported by the first lookup and not before, and expects `Invalid canonical catalogue manifest.` for schema version 2 instead of the lab's `Invalid generic catalogue envelope.`: no version 2 parser is registered until L4. `test_registered_definitions_are_the_installed_models` (lines 148-169) uses `models_v1.DEFINITIONS` and `unit`. `test_manifest_parsers_dispatch_by_schema_version` (lines 201-218) registers a local stand-in for L4's `parse_generic_manifest`, and patches the parser table before registering version 2 rather than after, so the stand-in never reaches other tests. Left out: `test_script_entry_points_use_the_registered_operations` (lines 130-145; `research.cli` comes with L4, `research.raw_cli` with L1) and lines 221-244 (the CLI registrations, L4, and the `raw_extensions` part, L1). New: the package registers the frozen definitions on the first lookup, registering them again is a no-op, and the table holds the 13 v1 models |
| `tests/test_archive_catalogue.py` | `python/tests/test_research_catalog.py` | adapted: `_archive` (lines 32-44) publishes the committed fixture's manifest and files instead of running the lab's ONS ingestion, curation and `from_ons` (domain code that stays in the lab); `test_models_are_not_available_data` (lines 47-51) counts the 13 definitions without `describe_models`, which stays in the lab; `test_ons_archive_search_pin_and_offline_cache` (lines 54-79, patching `data_platform_lakehouse.archive.catalogue._read`) and `test_archive_refuses_drift_and_missing_objects` (lines 116-134) are otherwise unchanged. The module-level `pytest.importorskip("duckdb")` (line 29) is dropped: nothing here curates. Left out: `test_article_contract_selects_exact_artifact_and_alias` (lines 82-113), which needs `research.contracts` and `research.cli`. New: the fixture is canonical and verified, its tables hold the schema, rows, years and geographies its manifest records (read back with DuckDB, skipped without it), and a pin names one exact table |
| `tests/test_lab_compatibility_archive.py` | - | new: byte-equality with the lab. The scenario code in the file (pasted verbatim) was run against the lab's `research/catalog.py`, `research/registry.py` and `research/definitions.py`, with the lab's own `LocalBlobStore` and `S3BlobStore`, at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen in 16 groups: canonical bytes and digests; the constants; catalogue and artifact keys for 12 identities; the 13 v1 definitions (order, names, `registry.columns()` for each, the lab's `describe_models()` and the SHA-256 of its canonical JSON, `unit()` on 52 names, columns of unregistered definitions); registrations, conflicts and the empty registry; every `TableEntry.describe()` and pin of the fixture manifest; a synthetic `gdp-resilience` manifest (model SQL fingerprints, Gold relations, source selection); `parse_manifest` on 77 variants of the fixture manifest and 6 other payloads; 13 `DatasetPin` validations; the `publish_catalogue` report and the objects it writes; 10 publication refusals and what each left behind; every S3 request of publication, discovery and loading against a logging in-memory client (bounded reads, truncated and oversized bodies, missing objects, catalogue budgets); `DataCatalog` listing, 9 searches, loads, the offline cache and its refusals; `_cache_write` and its `.research-` temporary files, through a recording `mkstemp`; read budgets; and manifest-parser registration and dispatch |
| `tests/fixtures/archive_v1/` | - | new: one v1 catalogue (`catalog/v1/bd9f502d....json`, its identity frozen) and its three Parquet tables (`parquet/v1/<sha256>.parquet`), in the archive's object layout. They were produced at the source commit by the lab's own code, as `_archive` in `python/tests/test_research_catalog.py` does: `_ingested_fixture` of `python/tests/test_ons_pay_curation.py` (its synthetic ONS CSV in a local Git repository), `curate_ons_pay`, `from_ons` and `publish_catalogue`. Git ran with fixed author and committer dates (2026-10-31T00:00:00Z) and no global or system configuration, so the registry commit, and with it every byte, is reproducible; two runs gave identical files. DuckDB 2.0.1 wrote the Parquet files, whose bytes are only re-verified here. `.gitattributes` marks the directory `-text -diff`, so Git never converts the manifest's line ending. Nothing comes from a deployed archive |
| `tests/test_dependency_boundary.py` | - | the L2 lines of `INIT_IMPORTS`: `archive/__init__.py` may import `archive.registry` and `archive.models_v1` |
| `.github/workflows/ci.yml` | - | the L2 lines of the import check: the frozen definitions are registered on the first lookup, and the canonical encoding is the lab's |

Stays in the lab: `research/definitions.py` (its builders and domain imports, `columns` and `describe_models`); the lab root's research and raw command loaders; `python/tests/test_research_catalog.py`, which curates real ONS data, and the CLI parts of `python/tests/test_research_registry.py`. When the lab imports these modules from here, its `research/definitions.py` re-exports `models_v1.DEFINITIONS`, `unit` and `register` and keeps its builders as a drift test, so the lab and this package register the same objects.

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
