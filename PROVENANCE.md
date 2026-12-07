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
