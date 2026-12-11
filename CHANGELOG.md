# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

## [0.5.0] - 2026-12-11

Lets a recipe omit rows that have no value in listed columns. Dependencies, existing recipes and
results, Parquet bytes and archive schemas are unchanged. The field adds nothing to a catalogue, so
any reader that accepts the table's format reads one curated with it (checked with 0.4.0).

### Added

- The optional `omit_rows_without` table field of the generic Silver recipe: a list of nullable
  columns; a row in which all of them are null is omitted before the quality gates, and
  `expected_rows` counts the rows kept. The gates refuse any such row that remains, including
  when the archive and partition steps re-read the Parquet. The manifest and catalogue entries
  keep their fields (the recipe SHA-256 binds the rule), so released readers read the result.
  `curate` adds `omitted_rows` to its result only for tables that declare the field; existing
  recipes, results, Parquet bytes and archive schemas are unchanged.

## [0.4.0] - 2026-12-10

Adds reviewed provider adapters for two European Commission sources. Dependencies, existing
recipes, Parquet bytes and archive schemas are unchanged.

### Added

- The `ec-oil-bulletin-prices` and `ec-oil-bulletin-rates` recipe formats
  (`curation.oil_bulletin`): the Weekly Oil Bulletin price history sheets, unpivoted to
  `date, geo, series, value`, and the duties and taxes sheets, as `tax, geo, since, product,
  value`, each by its fixed layout rules.
- The `ameco-zip` recipe format (`curation.ameco`): the AMECO bulk download as one row per series
  and year with a value, `geo, variable, country, sub_chapter, title, unit, year, value`.
- `curation.xlsx.sheet_cells` and `excel_date`: the literal cells of a worksheet with their kinds,
  sparse and by row, merged ranges allowed only in title rows, and whole-day dates in the 1900
  date system. `flat_rows` reads through the same parser and behaves as before.
- The v2 catalogue accepts the three formats. Clients must use this release or newer to read
  catalogues containing them.

## [0.3.1] - 2026-12-10

### Changed

- Licence: the PolyForm Noncommercial License 1.0.0 replaces the MIT License (see
  [LICENSE](LICENSE)). The code is that of 0.3.0, which remains available under the MIT License.
- Pin `data-platform-core` v0.2.1 (`11ea047d36dc5c1bc38b3950cd68f2c1568b94e3`) and
  `data-platform-connectors` v0.2.1 (`ceb498c094f7d2774f17a18a996bdffe5f55c9ce`): their 0.2.0 code
  under the same licence.

## [0.3.0] - 2026-12-08

Adds bounded, offline curation of flat Excel worksheets. Core and connectors remain pinned to
0.2.0; dependencies, existing recipes and archive schemas are unchanged.

### Added

- The `xlsx-flat` recipe format, with an explicit worksheet name and exact ordered header.
- Literal text, numeric and Boolean cells; sparse cells remain null. Formula results, merged
  cells, unsupported date conversion, external worksheet relationships and malformed inputs
  are refused.
- Generic Silver Parquet and v2 catalogue support for Excel sources, including offline
  regression and archive round-trip tests.

Existing CSV, JSON, Parquet and provider-adapter recipes retain their previous behaviour.
Clients must use this release or newer to read v2 catalogues containing `xlsx-flat` tables.

## [0.2.0] - 2026-12-07

Adds L7, extracted from `data-platform-lab` at commit
`41d96ffee3c3b6e59334e2a74820c529ff53e0eb` (see [PROVENANCE.md](PROVENANCE.md)). Requires
`data-platform-core` 0.2.0, `data-platform-connectors` 0.2.0 with its `s3` extra, and DataExcept
1.2.0. Nothing released in 0.1.0 changes.

### Added

- `data_platform_lakehouse.parquet.export`, query results to verified Parquet, extracted from
  `data-platform-lab` with only its imports changed (see [PROVENANCE.md](PROVENANCE.md)):
  `export_parquet` writes one `SELECT` result of an analytical engine to a temporary
  `.<name>.partial` file, reads it back with pyarrow (the `pyarrow` extra, imported on first use),
  compares its schema and canonical content SHA-256 with the result and renames it into place,
  never over an existing file; `ParquetExport`, whose `describe()` reports both digests; and
  `ExportError`, a `PublicationError`.
- `data_platform_lakehouse.archive.source`, source tables pinned to an exact catalogue version,
  extracted with its imports and the module docstring's two module names changed:
  `source_from_catalog` resolves catalogue and Parquet pins through `DataCatalog`, from the
  verified cache or from the curated archive with the `curated-read` role, into a `SourceTable`
  read with connectors' `read_parquet_rows`; `resolve_pinned_source` raises a catalogue's refusal
  as a `PublicationError` with the same message, for the provider commands of
  `data-platform-connectors` that install it. Core's table contract and connectors' Parquet reader
  are re-exported, the same objects, as in the lab.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_export_source.py`](tests/test_lab_compatibility_export_source.py)):
  the `describe()` keys and their order, the temporary name, the order of the export's steps and
  the files each case leaves, content digests, every refusal and how it is chained, the
  `SourceTable` built from each table of the v1 fixture catalogue and from stand-in entries (name
  normalisation included), the storage role, and the refusals of both source functions; Parquet
  file digests under DuckDB 2.0.1 and pyarrow 26.0.1.

### Changed

- Requires `data-platform-connectors` 0.2.0 (with its `s3` extra), whose analytical engine and
  Parquet row reader these modules use; it requires the same core tag, 0.2.0. No new extra: the
  export needs the `pyarrow` extra, and connectors' local engine the `duckdb` extra as well.

## [0.1.0] - 2026-12-07

First version, extracted from `data-platform-lab` at commit
`d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (see [PROVENANCE.md](PROVENANCE.md)). Requires
`data-platform-core` 0.2.0, `data-platform-connectors` 0.1.0 with its `s3` extra, and
DataExcept 1.2.0. DuckDB, pyarrow and PyIceberg are optional extras (`duckdb`, `pyarrow`,
`iceberg`).

### Added

- The raw mirror (Bronze), `data_platform_lakehouse.raw`, extracted from `data-platform-lab` at
  the source commit with only its imports, and two docstrings that named the lab, changed (see
  [PROVENANCE.md](PROVENANCE.md)):
  - `mirror`: `RawPin` and its `sha256/<digest>` object key, `ResolvedRaw`, `RawMirror`,
    `RawDataError`, `verify_raw_stream`, and `RawResolver`, which reads the local cache first,
    opens the mirror only on a miss and publishes an object into the cache only after its
    length and SHA-256 are verified;
  - `extensions`: the `CONTRACT_RESOLVERS` extension point, `register_contract_resolver` and
    `contract_resolver`, through which a higher layer supplies the consumer contract format;
  - `cli`: the raw-data command, and `open_registry_mirror`, which opens the mirror with the
    `raw-mirror-read` role of `data_platform_connectors.object_storage.roles`;
  - `inventory`: `read_inventory` and `reconcile`, the read-only audit of the mirror against a
    pinned registry inventory;
  - `inventory_cli`: the raw-inventory command.
- `docs/raw-registry-mirror.md` and `docs/raw-mirror-inventory.md`.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_raw.py`](tests/test_lab_compatibility_raw.py)): object keys,
  the cache layout and its temporary files, transports and resolution evidence, how streams are
  read and verified, inventory validation, reconciliation reports with their key order, and both
  commands' output, exit statuses and sanitised messages.
- `archive.registry`, the model definitions registry and the archive's extension points
  (`MODELS`, `MANIFEST_PARSERS`, `COMMANDS`); `archive.catalogue`, v1 catalogue manifests,
  `publish_catalogue`, `DataCatalog`, `DatasetPin`, `TableEntry` and the verified cache; and
  `archive.models_v1`, the 13 v1 model definitions with their unit resolver.
- `curation.generic`, generic Silver curation: v1 recipes planned against a pinned
  inventory, the reviewed JSON-stat, World Bank and SDMX-CSV adapters, the quality gates, and
  `curate`, which writes content-addressed Parquet and an immutable batch manifest with DuckDB
  (the `duckdb` extra, imported on first use); `curation.cli`, the curation command;
  `docs/generic-silver-curation.md` and the pilot recipe `configs/generic-silver-pilot.json`.
- `archive.generic`, schema version 2 catalogue manifests for generic Silver batches
  (`prepare_generic_manifest`, `from_generic` and `parse_generic_manifest`), which bind a curated
  batch to its trusted inputs, recheck its Parquet in DuckDB (the `duckdb` extra, imported on
  first use) and attribute every source; `archive.cli`, the archive command (`list`, `search`,
  `load`, `archive-generic`) and the tables through which higher layers register operations; the
  loader in `data_platform_lakehouse.archive` that registers the version 2 parser on the first
  lookup, so a schema version 2 manifest is parsed as one; and `docs/generic-research-archive.md`.
- `archive.partitioned`, schema version 3 partitioned catalogues: shards staged in a
  disk-backed DuckDB workspace (the `duckdb` extra, imported on first use), bisected to a byte
  budget and checked against the original rows, published with the catalogue last, and loaded
  by partition value through `PartitionCatalog`; `archive.partitioned_cli`, the partitioned-data
  command; `docs/partitioned-research-archive.md`; and `tests/test_archive_s3_live.py`, an opt-in
  test over a disposable S3-compatible service (`DPL_LAKEHOUSE_S3_LIVE=1`). The archive
  command's `--include-partitioned` now lists and searches partitioned tables.
- `data_platform_lakehouse.iceberg.catalog` (`IcebergCatalogConfig`, `build_catalog`; the
  `iceberg` extra) and `data_platform_lakehouse.iceberg.store` (`IcebergTableStore`), copied
  byte-for-byte from the lab's `iceberg/catalog.py` and `iceberg/store.py`, with
  `docs/iceberg-analytical-tables.md`.
- The Iceberg integration workflow: a round trip through the SQL catalogue on a disposable
  PostgreSQL 18.6 container and the warehouse on a disposable Garage v2.3.0 container, with
  neutral names and per-run keys; the same test runs offline against SQLite in every CI run.

### Differs from data-platform-lab

- Every command is a module, run with `python -m`: the raw-data and raw-inventory commands
  (`raw.cli`, `raw.inventory_cli`), generic curation (`curation.cli`), the archive command
  (`archive.cli`) and the partitioned-data command (`archive.partitioned_cli`). There are no
  console scripts.
- The lakehouse registers no contract resolver, so `--contract` raises `RegistryError` until a
  higher layer registers one; the lab registers its own.
- The v1 model definitions are frozen literals rather than built from curation and serving code,
  and `data_platform_lakehouse.archive` registers them, and the schema version 2 parser of
  `archive.generic`, through loaders on the first lookup, as the lab's package root does for its
  own; nothing is registered at import.
- The archive command registers none of the lab's other operations (`models`, `archive-gdp`,
  `archive-ons`, `resolve`).
- The live S3 test uses the generic fixture instead of the lab's ONS fixture, and no CI job runs
  it yet.
- The lab's smoke command (`iceberg/cli.py`), with its local defaults, and its package
  re-exports stay in the lab; `data_platform_lakehouse.iceberg` imports nothing.

### Kept from data-platform-lab

- The commands' program names (`data-platform-lab raw-data`, `data-platform-lab raw-inventory`),
  which their usage and argument errors carry, and the default cache `~/.cache/dpl/raw`, so
  existing caches are reused.
- Canonical manifest bytes and identities, the `catalog/v1`,
  `catalog/v2` and `parquet/v1` keys, the budgets, the `publish_catalogue` report, the
  `.research-` temporary files, every message, the v1 family names, `DiogoRibeiro7/data` and the
  definitions' Gold relations; `tests/test_lab_compatibility_archive.py` freezes them.
- The recipe format and `recipe_sha256`, every message, the SQL sent
  to DuckDB, the staging files, the receipt and manifest keys and their order, manifest identities
  and the `parquet/` and `manifests/` layout, `DiogoRibeiro7/data`, the program name
  `data-platform-lab generic-curate` and the default cache `~/.cache/dpl/raw`;
  `tests/test_lab_compatibility_curation.py` freezes them, the Parquet bytes under DuckDB 2.0.1.
- Schema version 2 manifest bytes, key order and identities, the `vintage_sha256`
  binding, the pinned metadata URLs, every message, the command's options, exit statuses and JSON
  output, its default cache `~/.cache/data-platform-lab/research`, and `DiogoRibeiro7/data`;
  `tests/test_lab_compatibility_generic_archive.py` freezes them, the curated Parquet under
  DuckDB 2.0.1.
- `_set_hash`, the `catalog/v3` keys, catalogue and partition-set
  identities, shard boundaries and bisection, the SQL and DuckDB settings, the staging file
  names, the publication and `load` reports, every message, the program name
  `data-platform-lab partitioned-data` and the default cache
  `~/.cache/data-platform-lab/research`; `tests/test_lab_compatibility_partitioned.py` freezes
  them, shard digests under DuckDB 2.0.1.
- The arguments `build_catalog` passes to PyIceberg's
  `load_catalog` (the `postgresql+psycopg://` rewrite, the `s3.*` properties and the `garage`
  default region), the identifier checks and every error message, frozen in
  `tests/test_lab_compatibility_iceberg.py`.
