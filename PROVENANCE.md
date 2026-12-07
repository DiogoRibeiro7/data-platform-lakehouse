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

### Import mapping

| Lab module | Here |
|---|---|
| `data_platform_lab.research.raw` | `data_platform_lakehouse.raw.mirror` |
| `data_platform_lab.research.raw_extensions` | `data_platform_lakehouse.raw.extensions` |
| `data_platform_lab.research.raw_cli` | `data_platform_lakehouse.raw.cli` |
| `data_platform_lab.research.inventory` | `data_platform_lakehouse.raw.inventory` |
| `data_platform_lab.research.inventory_cli` | `data_platform_lakehouse.raw.inventory_cli` |
| `data_platform_lab.config.environment`, `.config.errors`, `.config.extensions` | `data_platform_core.config.environment`, `.config.errors`, `.config.extensions` |
| `data_platform_lab.config.object_storage` | `data_platform_connectors.object_storage.roles` |
| `data_platform_lab.storage` (`StoredObject`) | `data_platform_core.storage.store` |
| `data_platform_lab.storage.s3` | `data_platform_connectors.object_storage.s3` |

At the source commit, the lab's `config/extensions.py` is byte-for-byte core's,
`config/environment.py` and `config/errors.py` differ from core's only in the package name, and
`config/object_storage.py` and `storage/s3.py` differ from connectors' `roles` and `s3` only in
their import lines and one docstring cross-reference. The files of this section were taken from
the lab's `3c77d31`, two merges after the source commit; `git diff d8ad4d5 3c77d31` changes none
of them, nor their tests and documents.

### Package: `src/data_platform_lakehouse/raw`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `mirror.py` | `python/src/data_platform_lab/research/raw.py` | copied, byte-for-byte: it imports no lab module. The object key `sha256/<digest>` (`RawPin.key`, lines 41-44), the cache entry at `<cache root>/<key>` (line 112) and its temporary file in the same directory (line 124), the transports `cache` and `r2` (lines 117 and 136), `ResolvedRaw.describe()` (lines 55-63), the 1 MiB read size (line 14) and every error message are therefore the lab's |
| `extensions.py` | `python/src/data_platform_lab/research/raw_extensions.py` | adapted: the import lines (13-14, now 13-15) name core's `config.extensions` and `raw.mirror`. Two docstrings named the lab: the module docstring's sentence on who adds the loader (lines 3-5) now says a composition root adds it and points to core's `config.extensions`, and the `RegistryError` cross-reference (line 29, now 30) names core's. `CONTRACT_RESOLVERS` and its name, the module global `_resolvers`, the registration rule and both messages are unchanged |
| `cli.py` | `python/src/data_platform_lab/research/raw_cli.py` | copied: the import lines (12-16, now 12-17) name the modules in the mapping, and the import in the `__main__` branch (line 95, now 96) names `data_platform_lakehouse.raw.cli`, so a script run still uses the importable module and its registrations. Kept deliberately: the program name `data-platform-lab raw-data` (line 45), which every usage and argument error carries, and the default cache root `~/.cache/dpl/raw` (line 52), so the lab's existing caches are reused. The module global `S3BlobStore` (a patch target), the backends, the argument rules and their messages, the sanitised failure message (line 89) and the JSON output are unchanged |
| `inventory.py` | `python/src/data_platform_lab/research/inventory.py` | copied: the import lines (15-16) become `StoredObject` from core's `storage.store` (line 13, with the third-party imports, before `dataexcept`) and the mirror's names from `raw.mirror` (line 16). The key pattern, the 16 MiB document limit, every validation message, the statuses, and the report's keys, their order and values are unchanged |
| `inventory_cli.py` | `python/src/data_platform_lab/research/inventory_cli.py` | copied: the import lines (11-14, now 11-15) name core's `config.environment` and `config.errors`, `raw.cli` and `raw.inventory`. Kept deliberately: the program name `data-platform-lab raw-inventory` (line 20). The exit statuses (3 for the configuration, 1 for a failed audit, 2 for incomplete coverage), the messages and the `__main__` branch are unchanged |

`raw/__init__.py` is L0's, unchanged.

### Left in the lab

The consumer contract format (`research/raw_contracts.py`) and the module that registers its
resolver (`research/raw_contracts_cli.py`), which belong to a higher layer
(`data-platform-access`, A3); the composition root's loader that registers that resolver on
`CONTRACT_RESOLVERS` (`python/src/data_platform_lab/__init__.py`, lines 42-46 and 52); and the
umbrella command that runs the two `main` functions as `data-platform-lab raw-data` and
`raw-inventory` (`python/src/data_platform_lab/cli/main.py`, lines 46, 48 and 105-106).

### Tests: `tests`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `test_raw_resolver.py` | `python/tests/test_raw_resolver.py` | copied: the import lines (16-17) name `raw.cli` and `raw.mirror`, and the `from_boto3` patch target (line 127) is `data_platform_lakehouse.raw.cli.S3BlobStore.from_boto3`. Its fixtures were already neutral |
| `test_raw_inventory.py` | `python/tests/test_raw_inventory.py` | copied: the import lines (16-19, now 15-19) name core's `storage.store` (line 15, with the third-party imports) and `raw.inventory`, `raw.inventory_cli` and `raw.mirror`, and the patch target (line 188) is `data_platform_lakehouse.raw.inventory_cli.open_registry_mirror`. Its fixtures were already neutral |
| `test_raw_extensions.py` | `python/tests/test_research_registry.py` | adapted, the raw mirror's parts. `test_cli_operations_register_once_and_never_replace_another` (lines 233-244) for the contract resolver: the lab registered its own resolver first (`raw_contracts_cli.register()`, line 236), which stays in the lab, so a stand-in is registered here. The `isolated` fixture (lines 86-91), `_imports` (lines 62-71) and `_run` (lines 74-83) are adapted to the extension point and the package. The rule that `raw_cli` and `raw_extensions` do not import the archive or the contracts (lines 57-58, checked at lines 94-102) becomes: no raw module imports another part of the lakehouse. The raw half of `test_script_entry_points_use_the_registered_operations` (lines 134-145) depends on the lab's resolver; here a script run with no resolver fails with `RegistryError`, a script run with a registered resolver that fails exits 1 with the sanitised message, and two more script runs resolve offline and fail an audit closed. New: the empty lookup, loaders running until one succeeds, and the five modules this section adds |
| `test_lab_compatibility_raw.py` | - | new: byte-equality with the lab. The scenario code in the file (pasted verbatim) was run against the lab's modules at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen in 184 cases: 20 pins, keys, validation errors and `describe()` outputs; 11 streams read, copied or rejected by `verify_raw_stream`; 19 resolutions, each in an empty cache, against a recording mirror (requests, the temporary file while an object is read, the evidence, the cache listing, corrupt, short and directory cache entries, length mismatches, missing objects, read and factory failures, and another writer publishing first); 7 cases of the contract-resolver extension point; 31 runs of the raw-data command and its final cache listing (output, exit status, every `S3BlobStore.from_boto3` call with the constructor replaced by a recorder, every mirror request, and the default cache root); 10 `open_registry_mirror` settings cases with their `ConfigurationError` summaries; 58 inventory documents; 11 reconciliation reports, compared with their key order; and 16 runs of the raw-inventory command. The fixtures are neutral, the credentials are fake values of the shape R2 requires, and no settings file is read. Not frozen: argparse's own message for an invalid `--backend` choice, whose quoting changed in Python 3.12 |

### Documents: `docs`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `raw-registry-mirror.md` | `docs/raw-registry-mirror.md` | adapted: the link to the lab's configuration document (line 17) is replaced by the connectors module that defines the role; the real mirror bucket's name (line 19) is gone ("the registry mirror's bucket"); the lab's `config check` command (line 25) is replaced by the role's `describe()`, and a new paragraph says the commands are modules that keep the lab's usage; the two `poetry run data-platform-lab raw-data` commands (lines 29 and 32) run `python -m data_platform_lakehouse.raw.cli`; the Python example imports `data_platform_lakehouse.raw.mirror` (line 50); the mirror paragraph (lines 58-61) names connectors' `S3BlobStore` and `open_registry_mirror`; and the batch section (lines 63-76) says that a higher layer registers the contract resolver and that the lab does, with neutral paths instead of a consumer repository's name and two of its contract files. The rest is unchanged |
| `raw-mirror-inventory.md` | `docs/raw-mirror-inventory.md` | adapted: the command (line 43) runs `python -m data_platform_lakehouse.raw.inventory_cli`. The link to `generic-silver-curation.md` (line 74) is kept; that document arrives with L3. Nothing else changed |

### Repository files

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `.github/workflows/ci.yml`, the import check's L1 section | - | new: in every wheel environment (without extras and with each extra), a cached object resolves offline, and `open_registry_mirror` builds connectors' S3 adapter from fake settings without sending a request |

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
| `tests/test_archive_registry.py` | `python/tests/test_research_registry.py` | slice and adapted: lines 62-83 (`_imports`, `_run`) and 86-218, with the imports rewritten. `_FORBIDDEN` (lines 43-59) lists this package's modules, `archive/models_v1.py` among them (it must not import curation code). `test_first_lookup_registers_what_importing_the_catalogue_used_to` (lines 105-127) imports `archive.catalogue`, checks that `models_v1` is imported by the first lookup and not before, and, until L4 registered the version 2 parser, expected `Invalid canonical catalogue manifest.` for schema version 2; L4 restores the lab's `Invalid generic catalogue envelope.` (see its row below). `test_registered_definitions_are_the_installed_models` (lines 148-169) uses `models_v1.DEFINITIONS` and `unit`. `test_manifest_parsers_dispatch_by_schema_version` (lines 201-218) registers a local stand-in for L4's `parse_generic_manifest`, and patches the parser table before registering version 2 rather than after, so the stand-in never reaches other tests. Left out: `test_script_entry_points_use_the_registered_operations` (lines 130-145; `research.cli` comes with L4, `research.raw_cli` with L1) and lines 221-244 (the CLI registrations, L4, and the `raw_extensions` part, L1). New: the package registers the frozen definitions on the first lookup, registering them again is a no-op, and the table holds the 13 v1 models |
| `tests/test_archive_catalogue.py` | `python/tests/test_research_catalog.py` | adapted: `_archive` (lines 32-44) publishes the committed fixture's manifest and files instead of running the lab's ONS ingestion, curation and `from_ons` (domain code that stays in the lab); `test_models_are_not_available_data` (lines 47-51) counts the 13 definitions without `describe_models`, which stays in the lab; `test_ons_archive_search_pin_and_offline_cache` (lines 54-79, patching `data_platform_lakehouse.archive.catalogue._read`) and `test_archive_refuses_drift_and_missing_objects` (lines 116-134) are otherwise unchanged. The module-level `pytest.importorskip("duckdb")` (line 29) is dropped: nothing here curates. Left out: `test_article_contract_selects_exact_artifact_and_alias` (lines 82-113), which needs `research.contracts` and `research.cli`. New: the fixture is canonical and verified, its tables hold the schema, rows, years and geographies its manifest records (read back with DuckDB, skipped without it), and a pin names one exact table |
| `tests/test_lab_compatibility_archive.py` | - | new: byte-equality with the lab. The scenario code in the file (pasted verbatim) was run against the lab's `research/catalog.py`, `research/registry.py` and `research/definitions.py`, with the lab's own `LocalBlobStore` and `S3BlobStore`, at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen in 16 groups: canonical bytes and digests; the constants; catalogue and artifact keys for 12 identities; the 13 v1 definitions (order, names, `registry.columns()` for each, the lab's `describe_models()` and the SHA-256 of its canonical JSON, `unit()` on 52 names, columns of unregistered definitions); registrations, conflicts and the empty registry; every `TableEntry.describe()` and pin of the fixture manifest; a synthetic `gdp-resilience` manifest (model SQL fingerprints, Gold relations, source selection); `parse_manifest` on 77 variants of the fixture manifest and 6 other payloads; 13 `DatasetPin` validations; the `publish_catalogue` report and the objects it writes; 10 publication refusals and what each left behind; every S3 request of publication, discovery and loading against a logging in-memory client (bounded reads, truncated and oversized bodies, missing objects, catalogue budgets); `DataCatalog` listing, 9 searches, loads, the offline cache and its refusals; `_cache_write` and its `.research-` temporary files, through a recording `mkstemp`; read budgets; and manifest-parser registration and dispatch |
| `tests/fixtures/archive_v1/` | - | new: one v1 catalogue (`catalog/v1/bd9f502d....json`, its identity frozen) and its three Parquet tables (`parquet/v1/<sha256>.parquet`), in the archive's object layout. They were produced at the source commit by the lab's own code, as `_archive` in `python/tests/test_research_catalog.py` does: `_ingested_fixture` of `python/tests/test_ons_pay_curation.py` (its synthetic ONS CSV in a local Git repository), `curate_ons_pay`, `from_ons` and `publish_catalogue`. Git ran with fixed author and committer dates (2026-10-31T00:00:00Z) and no global or system configuration, so the registry commit, and with it every byte, is reproducible; two runs gave identical files. DuckDB 2.0.1 wrote the Parquet files, whose bytes are only re-verified here. `.gitattributes` marks the directory `-text -diff`, so Git never converts the manifest's line ending. Nothing comes from a deployed archive |
| `tests/test_dependency_boundary.py` | - | the L2 lines of `INIT_IMPORTS`: `archive/__init__.py` may import `archive.registry` and `archive.models_v1` |
| `.github/workflows/ci.yml` | - | the L2 lines of the import check: the frozen definitions are registered on the first lookup, and the canonical encoding is the lab's |

Stays in the lab: `research/definitions.py` (its builders and domain imports, `columns` and `describe_models`); the lab root's research and raw command loaders; `python/tests/test_research_catalog.py`, which curates real ONS data, and the CLI parts of `python/tests/test_research_registry.py`. When the lab imports these modules from here, its `research/definitions.py` re-exports `models_v1.DEFINITIONS`, `unit` and `register` and keeps its builders as a drift test, so the lab and this package register the same objects.

## L3: Silver curation

The files were copied from the lab's `main` at `3c77d31` ("Merge pull request #183");
`git diff d8ad4d5 3c77d31` changes none of them, nor their tests, document and pilot recipe. Line
numbers on the right are the lab's.

Import mapping:

| Lab module | Here |
|---|---|
| `data_platform_lab.curation.generic` | `data_platform_lakehouse.curation.generic` |
| `data_platform_lab.curation.generic_cli` | `data_platform_lakehouse.curation.cli` |
| `data_platform_lab.research.inventory`, `.research.raw`, `.research.raw_cli` | `data_platform_lakehouse.raw.inventory`, `.raw.mirror`, `.raw.cli` (L1) |
| `data_platform_lab.config.environment`, `.config.errors` | `data_platform_core.config.environment`, `.config.errors` |

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/curation/generic.py` | `python/src/data_platform_lab/curation/generic.py` | copied: the two import lines (19-20) name `raw.inventory` and `raw.mirror`, and every other line is the lab's, at the same line number. DuckDB is still imported on first use through the module global `import_module` (lines 15 and 595), so the module imports without the `duckdb` extra and `read_plan` needs no driver. Unchanged, as the compatibility test checks: the v1 recipe, its 1 MiB limit and `recipe_sha256`, the SHA-256 of the recipe bytes (lines 122-184); every validation and quality-gate message; the three provider adapters and their 64 MiB limit; the settings and SQL sent to DuckDB (lines 546-550 and 598-599); the temporary directories, one for adapted rows (`<index>.jsonl`, lines 533 and 538) and one for staging in the output root (`<index>.parquet` and `manifest.json`, lines 604, 608 and 624); publication by hard link, which refuses other bytes under an existing name (`_publish`, lines 488-495); the table receipt and the manifest, with their keys in order (lines 560-583 and 610-619); the manifest's canonical encoding and identity (lines 620-621); and the `parquet/<sha256>.parquet` and `manifests/<sha256>.json` layout (lines 582 and 626). Kept deliberately: `DiogoRibeiro7/data` (line 613), the public registry, which every manifest records. `_count`, `_digest` and `_identifier`, which the lab's `research/partitioned.py` imports (L5), keep their names |
| `src/data_platform_lakehouse/curation/cli.py` | `python/src/data_platform_lab/curation/generic_cli.py` | copied: the import lines (12-17, now 12-18) name core's `config.environment` and `config.errors`, `curation.generic`, `raw.cli`, `raw.inventory` and `raw.mirror`, and every line below moves down by one. Kept deliberately: the program name `data-platform-lab generic-curate` (line 22), which every usage and argument error carries, and the default cache root `~/.cache/dpl/raw` (line 30), the raw-data command's, so the lab's existing caches are reused. The module globals `open_registry_mirror` and `RawResolver` (patch targets), the `offline` and `r2` backends, both argument errors (lines 35 and 37), the plan JSON (lines 50-55), the exit statuses (2 for the configuration, 1 for any other failure, with the sanitised message of line 66) and the sorted JSON output are unchanged. The `__main__` branch (lines 70-71) is the lab's: it calls `main()` and, unlike `raw_cli`'s, imports nothing, because curation registers nothing that a script run would miss |

`curation/__init__.py` is L0's, unchanged.

Left in the lab: `curation/__init__.py`, whose docstring describes the lab's curated models; the
umbrella command that runs `main` as `data-platform-lab generic-curate`
(`python/src/data_platform_lab/cli/main.py`, lines 18 and 83); `orchestration/research_refresh.py`
(line 11), which imports `curation.generic`; and the lab's GDP and ONS curation modules, domain
code. `research/generic_archive.py` and `research/partitioned.py`, which import
`curation.generic`, come with L4 and L5.

Tests and fixtures:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_generic_curation.py` | `python/tests/test_generic_curation.py` | copied: the import lines (13-16) name `curation.cli`, `curation.generic`, `raw.inventory` and `raw.mirror`, in Ruff's order, and the patch target (line 160) is `data_platform_lakehouse.curation.cli.open_registry_mirror`. Its fixtures were already neutral |
| `tests/test_generic_adapters.py` | `python/tests/test_generic_adapters.py` | copied, with type arguments for `mypy --strict`, which this repository runs on its tests and the lab only on `src`: the import lines (11-13, now 12-14) name `curation.generic`, `raw.inventory` and `raw.mirror`; `from typing import Any, cast` is added (line 8 here); `_run` takes `list[dict[str, object]]` columns and returns `list[tuple[object, ...]]` (lines 20 and 23), casts the receipt's tables (line 54) and annotates the rows it returns (line 58, now 59-61); `_col` returns `dict[str, object]` (line 61). No test changed. Its fixtures were already neutral |
| `tests/test_lab_compatibility_curation.py` | - | new: byte-equality with the lab. The scenario code in the file (pasted verbatim) was run against the lab's `curation/generic.py` and `curation/generic_cli.py`, with its `research/inventory.py`, `research/raw.py` and `tables.py`, at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen in 15 groups: the constants, patterns, adapter table and dataclasses; 10 plans, among them every format and type and the pilot recipe, with their `recipe_sha256`; 58 malformed or borderline recipes and their outcomes; the curation of each of 10 inputs (CSV, gzip CSV, Parquet, JSON, JSON lines, JSON-stat, a World Bank page, SDMX-CSV, an exact `BIGINT` through SDMX-CSV and every type through JSON) and of a batch of four tables, each with its receipt, manifest, the SQL sent to DuckDB (through a logging connection), the temporary directories and their files (through a recording `tempfile`), the output, a replay, and every table read back with its schema, rows and `canonical_sha256` (core's here); 21 quality-gate failures and 6 unresolvable or overlapping sources and outputs, with what each left behind; 10 runs over changed, replaced or removed immutable outputs; 5 `_publish` cases; 47 JSON-stat, 29 World Bank and 27 SDMX-CSV adapter cases; the typed conversion of 29 values to each type; header counts and cube positions; and 25 runs of the curation command (output, exit status, every `open_registry_mirror` call and mirror read, and the default cache root through a recording `RawResolver`), a script run, and the files the runs wrote. The Parquet bytes depend on the DuckDB version that writes them, and so do the manifests and receipts that record their digests: they are kept under each case's `with DuckDB 2.0.1` key and compared only under DuckDB 2.0.1, the lock's; everything else is compared with any version. The lakehouse modules gave the same values on Linux (Python 3.12, DuckDB 2.0.1), Parquet bytes included. All inputs are neutral, the mirror settings are fake values and no settings file is read |
| `tests/fixtures/curation/` | - | new: the two binary inputs of the compatibility test, whose bytes the lab's tests generate at run time: `observations.csv.gz`, the gzip CSV of `python/tests/test_generic_curation.py` (line 60) with a zero modification time, and `observations.parquet`, written once by DuckDB 2.0.1 (one thread) from the statement of its `test_parquet_input` (lines 89-91). `.gitattributes` marks the directory `-text -diff` |
| `tests/test_dependency_boundary.py` | - | unchanged: L0 already allows `duckdb` in `curation/generic.py` alone, for its import on first use (line 595) |

Documents, recipe and CI:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `docs/generic-silver-curation.md` | `docs/generic-silver-curation.md` | adapted: the introduction (lines 4-7) says "the frozen v1 GDP and ONS models" and "Version 1 catalogues of those models" for the lab's existing models and catalogue, and "a database or object store" for the lab's Neon and R2; the install step (lines 12-16) is this package's `duckdb` extra instead of the lab's `analytics` extra; the recipe path (line 27) is relative to this repository's root; the three `poetry run data-platform-lab generic-curate` commands (lines 32-35) run `python -m data_platform_lakehouse.curation.cli`, and a new paragraph says that the module keeps the lab command's usage and messages. The link to `generic-research-archive.md` (line 6) is kept; that document arrives with L4. Nothing else changed |
| `configs/generic-silver-pilot.json` | `configs/generic-silver-pilot.json` | copied unchanged: it names two public canonical files of `DiogoRibeiro7/data` (`datasets/house-techno-origins-and-earnings-2026-12-01/raw/city_population.csv` and `datasets/nypd-murders-1939-2017-2026-12-03/raw/nypd_murders_1939_2017.csv`) and nothing deployed. The compatibility test plans it |
| `.github/workflows/ci.yml` | - | the L3 section of the wheel import check, new: a recipe is planned without DuckDB; with the `duckdb` extra, a cached CSV is curated into the content-addressed layout (the identity is the SHA-256 of the manifest bytes, the manifest names `DiogoRibeiro7/data`, and the artifact is named by its SHA-256); without it, `curate` raises `ModuleNotFoundError` for `duckdb` and writes nothing; the command's `open_registry_mirror` is the raw-data command's |

## L4: generic v2 archive

The files were copied from the lab's `main` at `3c77d31` ("Merge pull request #183");
`git diff d8ad4d5 3c77d31` changes none of them, nor their tests and document: between the two,
only the lab root `__init__.py` changed, by the 7 lines of its TiDB default. Line numbers on the
right are the lab's at `3c77d31`.

Import mapping:

| Lab module | Here |
|---|---|
| `data_platform_lab.research.generic_archive` | `data_platform_lakehouse.archive.generic` |
| `data_platform_lab.research.cli` | `data_platform_lakehouse.archive.cli` |
| `data_platform_lab.research.catalog`, `.research.registry` | `data_platform_lakehouse.archive.catalogue`, `.archive.registry` (L2) |
| `data_platform_lab.curation.generic` | `data_platform_lakehouse.curation.generic` (L3) |
| `data_platform_lab.research.inventory` | `data_platform_lakehouse.raw.inventory` (L1) |
| `data_platform_lab.research.partitioned`, imported on first use by `--include-partitioned` | `data_platform_lakehouse.archive.partitioned` (L5) |
| `data_platform_lab.config.environment`, `.config.errors` | `data_platform_core.config.environment`, `.config.errors` |
| `data_platform_lab.config.object_storage` | `data_platform_connectors.object_storage.roles` |
| `data_platform_lab.storage` for `BlobStore` | `data_platform_core.storage.store` |
| `data_platform_lab.storage` for `LocalBlobStore` | `data_platform_connectors.object_storage.local` |

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_lakehouse/archive/generic.py` | `python/src/data_platform_lab/research/generic_archive.py` | copied: the import lines (11-12 and 27-28) name `archive.catalogue` (line 11 here) and `archive.registry`, `curation.generic` and `raw.inventory` (lines 26-33 here; Ruff wraps the `curation.generic` import, which no longer fits on one line), so every line below moves down by five. Unchanged, as the compatibility test checks: the v2 manifest, which is the curation receipt with `schema_version` 2, `vintage_sha256` and the `sources` attribution, in that key order (lines 372-379), its canonical bytes and identity; `_receipt_bytes` (lines 88-90), the receipt's original encoding, so that `vintage_sha256` is the curation manifest's SHA-256; `_metadata_url` (lines 84-85), pinned to the registry commit; every validation and message, and the 1 MiB manifest budget; the `TableEntry` metadata that `describe()` reports; and the check of every Parquet file in DuckDB before publication (lines 409-424), with its `silver_rows` temporary table. DuckDB is still imported on first use through the module global `import_module` (lines 7 and 409), so the module imports without the `duckdb` extra, and `parse_generic_manifest` and `prepare_generic_manifest` need no driver. Kept deliberately: `DiogoRibeiro7/data` (line 30), the public registry, which every v2 manifest records and is checked against, and the v1 family names `gdp-resilience` and `ons-pay` (line 31), which a generic dataset ID may not use. `_catalog_attribution` keeps its name: the lab's `orchestration/research_refresh.py` imports it (line 27). `register()` and its call at import (lines 431-436) are the lab's |
| `src/data_platform_lakehouse/archive/cli.py` | `python/src/data_platform_lab/research/cli.py` | copied: the import lines (11-19 and 29-30, now 11-22 and 32) name connectors' `object_storage.local` and `object_storage.roles`, core's `config.environment`, `config.errors` and `storage.store`, and `archive.registry`, `archive.catalogue` and `archive.generic`; Ruff puts core and connectors with the third-party imports, so every line below moves down by two. Three more lines name modules: the `_store` docstring's cross-reference (line 131, now 133) names `data_platform_connectors.object_storage.roles`; the import that `--include-partitioned` makes on first use (line 239, now 241) names `data_platform_lakehouse.archive.partitioned`, with `# type: ignore[import-not-found]` until L5 adds that module (until then the option fails with the sanitised message); and the `__main__` branch (lines 262-267) imports `main` from `data_platform_lakehouse.archive.cli`, so a script run uses the importable module and its registrations. Unchanged: the module globals `_store` (which the lab's tests patch), `resolve_object_store` and `DataCatalog`; the operation tables `_REPORTS`, `_ARCHIVE_SOURCES` and `_CATALOG_QUERIES`, `_BUILT_IN`, `register_report`, `register_archive_source` and `register_catalog_query`, with their messages; `main()` and its signature; the `curated-read` and `curated-publish` roles; the argument rules and their messages; the exit statuses (2 with the configuration error's summary, 1 with the sanitised message of line 257); and the canonical JSON output. Kept deliberately: the program name, which the parser takes from `sys.argv[0]` as in the lab (the module passes none; run as the lab's `data-platform-lab research-data`, its usage names `data-platform-lab`), and the description, the module docstring; the default cache root `~/.cache/data-platform-lab/research` (line 165, now 167), so the lab's existing caches are reused; and the options that only operations registered by higher layers read (`--contract`, `--sources`, `--handoff-dir`, `--prepared-receipt`, `--vintage-sha256`, `--source-sha256`), so the lab's registrations keep working. There is no console script |
| `src/data_platform_lakehouse/archive/__init__.py` | `python/src/data_platform_lab/__init__.py` | adapted, the L4 part: `_register_manifest_parsers` (lines 34-38) imports `archive.generic` instead of `research.generic_archive`, and is added to `MANIFEST_PARSERS` as in line 57. The import names its module in full (`import data_platform_lakehouse.archive.generic as generic`), so the boundary test's `INIT_IMPORTS` allows it, and importing the package still imports neither loader's module. The docstring now names both loaders |

Left in the lab: the lab root's `_register_research_commands` (lines 41-46 and 58), which registers the operations of `research/adapters_cli.py` (`models`, `archive-gdp`, `archive-ons`, domain models) and `research/contracts_cli.py` (`resolve`, article contracts, which belong to `data-platform-access`), with `research/adapters.py`, `research/contracts.py` and their tests; `orchestration/research_refresh.py` and `orchestration/research_refresh_cli.py`, which import `from_generic` and `_catalog_attribution` (line 27) and `_store` (line 15); the umbrella command that runs `main` as `data-platform-lab research-data` (`python/src/data_platform_lab/cli/main.py`, lines 45 and 109); and the documents `research-data-reuse.md` and `central-research-refresh.md`. The root's own `_register_manifest_parsers` stays until the lab imports these modules from here. `research/partitioned.py` and `research/partitioned_cli.py`, which import `research.generic_archive` and `research.cli`, come with L5.

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_generic_archive.py` | `python/tests/test_generic_archive.py` | copied, with one part left out: the import lines (11-14 and 25-29) name connectors' `object_storage.local`, `archive.catalogue`, `archive.cli`, `archive.generic`, `curation.generic` and `raw.inventory`, and `_archive` comes from L2's `test_archive_catalogue` (line 11), which publishes the committed v1 fixture instead of curating ONS data; `_fixture` is L3's. The patch target (line 167, now 148) is `data_platform_lakehouse.archive.cli._store`. Left out: in `test_publish_and_resolve_generic_with_existing_catalogue`, the article contract that lines 134-154 write and resolve with `research.contracts`, which belongs to `data-platform-access`; the offline catalogue loads the same pin instead, and a comment says so. The module docstring (line 1) says "beside an existing v1 catalogue" instead of "and existing research data contracts". Its fixtures were already neutral |
| `tests/test_archive_registry.py` | `python/tests/test_research_registry.py` | the L4 parts, which L2 left out or replaced. `_FORBIDDEN` gains `archive/generic.py` and `archive/cli.py`, which must not import `models_v1` (lines 50-56; the other modules named there do not exist here). `test_first_lookup_registers_what_importing_the_catalogue_used_to` expects the lab's `Invalid generic catalogue envelope.` (line 126), now that the package registers the version 2 parser. `test_manifest_parsers_dispatch_by_schema_version` is the lab's (lines 201-218), with `parse_generic_manifest` from `archive.generic` instead of L2's stand-in. `test_script_entry_points_use_the_registered_operations` (lines 130-133): the lab runs `research.cli models`, a report its `adapters_cli` registers; here a script run registers a `models` report through a `COMMANDS` loader on the importable module, which the `__main__` branch must use, and `python -m data_platform_lakehouse.archive.cli list` on an empty local archive prints `{"datasets":[]}`. `test_research_cli_lists_registered_operations_in_order` and `test_cli_operations_register_once_and_never_replace_another` (lines 221-242): the lab registers its own operations; here stand-ins under the lab's names (`models`, `archive-gdp`, `archive-ons`, `resolve`) are registered in empty tables (the `operations` fixture), and the usage line and the messages are the lab's. The raw parts (lines 134-145 and 243-244) are L1's |
| `tests/test_lab_compatibility_generic_archive.py` | - | new: byte-equality with the lab. The scenario code in the file (pasted verbatim) was run against the lab's `research/generic_archive.py` and `research/cli.py`, with its `research/catalog.py`, `research/registry.py`, `research/inventory.py`, `research/raw.py`, `curation/generic.py` and `storage` package, at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0, DuckDB 2.0.1 and pyarrow 26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen in 8 groups: 15 constants (the registry, the reserved families, the patterns and field sets, `_metadata_url`, `_receipt_bytes` and its agreement with curation's encoding, keyword defaults, the registered version 2 parser and a conflicting one, and the command's `__all__`, built-in operations, curated prefix, description and defaults); the v2 manifest of a fixture batch, whose one table is L3's committed `tests/fixtures/curation/observations.parquet`: its canonical bytes and identity, the binding of `vintage_sha256` to the receipt's original bytes, the pinned metadata URLs, its entries, their `describe()` through `parse_manifest`, and the candidates; publication beside L2's v1 fixture catalogue (both reports, the objects written, a replay, the listing, 5 searches, a pin, loads online and offline, the cache, and the missing-column and corrupt-cache refusals); `parse_generic_manifest` on 89 variants of the manifest, and 6 more cases (artifact budgets, the identity recorded as given, dispatch); 38 cases of `prepare_generic_manifest` and `from_generic` on changed receipts, recipes, registry catalogues, budgets and Parquet files, and the files `from_generic` reads; 32 runs of the archive command, each with the files it left in the local archive, a stand-in remote and the cache (output, exit status, every `_store` call and every storage role resolved, with its `describe()`; the S3 store is replaced by a local one): plans, publication and its replay, list, search, load online and offline, r2 with reader, publisher and legacy settings, and every refusal; the default cache root; 11 cases of operations that a higher layer registers (their order, conflicts and runs, a failing source's sanitised message, an unknown option); and a batch curated from a CSV by DuckDB, as the lab's tests build it, then planned and published by the command. The Parquet bytes it curates, and the manifest and command output that record their digests, are kept under its `with DuckDB 2.0.1` key and compared only under DuckDB 2.0.1, the lock's; everything else is compared with any version. Not frozen here: `--include-partitioned`, which needs L5 and is frozen there, and argparse's own message for an invalid choice, whose quoting changed in Python 3.12. All inputs are neutral, the storage settings are fake values and no settings file is read |
| `tests/test_dependency_boundary.py` | - | the L4 line of `INIT_IMPORTS`: `archive/__init__.py` may import `archive.generic`. L0 already allows `duckdb` in `archive/generic.py`, for its import on first use (line 409) |

Documents and CI:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `docs/generic-research-archive.md` | `docs/generic-research-archive.md` | adapted: the storage sentence (lines 7-8) says "one curated archive: a local directory, or an S3-compatible bucket under the `research/curated` key prefix of the curated storage roles" instead of "the existing `research/curated` R2 prefix"; the recipe path (line 22) is relative to this repository's root; the four `poetry run data-platform-lab research-data` commands (lines 27-28 and 49-50) run `python -m data_platform_lakehouse.archive.cli`, and a new paragraph says that there is no console script and that the module keeps the lab command's options, messages and JSON output; the writer-credentials sentence (lines 35-38) names connectors' `curated-publish` role, with the curated archive's own bucket and key pair, instead of linking `research-data-reuse.md`; "Neon write" (line 44) is "database write"; the contract sentence (line 61) says that article contracts and their `resolve` operation belong to a higher layer, which registers it with this command, because the operation is not built in; and the paragraph on the central research refresh (lines 72-75), which links `central-research-refresh.md`, is left out. The link to `partitioned-research-archive.md` (line 70) is kept; that document arrives with L5. Nothing else changed |
| `.github/workflows/ci.yml` | - | the L4 section of the wheel import check, new: the version 2 parser is registered on the first lookup, the curated prefix is `research/curated`, and the command lists an empty local archive, with or without DuckDB; with the `duckdb` extra, a cached CSV is curated, planned and published to a local archive by the command, the catalogue is stored as `catalog/v2/<identity>.json`, and the listed table records the curation manifest as its `vintage_sha256` and `DiogoRibeiro7/data` as its registry |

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
