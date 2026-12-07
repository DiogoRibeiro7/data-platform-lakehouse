# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

<!--
One marker per planned pull request: each records its changes below its own marker, so that
parallel pull requests never edit the same lines. The release pull request folds the entries
into the version's section (Added, Differs from data-platform-lab, Kept from data-platform-lab)
and removes the markers.
-->

<!-- L0 scaffold: packaging, CI, the dependency boundary; summarised at the release. -->

<!-- L1 raw mirror (Bronze): raw.mirror, raw.extensions, raw.cli, raw.inventory, raw.inventory_cli -->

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

### Differs from data-platform-lab

- The two commands are modules, run with `python -m`; there are no console scripts.
- The lakehouse registers no contract resolver, so `--contract` raises `RegistryError` until a
  higher layer registers one; the lab registers its own.

### Kept from data-platform-lab

- The commands' program names (`data-platform-lab raw-data`, `data-platform-lab raw-inventory`),
  which their usage and argument errors carry, and the default cache `~/.cache/dpl/raw`, so
  existing caches are reused.

<!-- L2 archive core: archive.registry, archive.catalogue, archive.models_v1 and its loader -->

- Added: `archive.registry`, the model definitions registry and the archive's extension points
  (`MODELS`, `MANIFEST_PARSERS`, `COMMANDS`); `archive.catalogue`, v1 catalogue manifests,
  `publish_catalogue`, `DataCatalog`, `DatasetPin`, `TableEntry` and the verified cache; and
  `archive.models_v1`, the 13 v1 model definitions with their unit resolver.
- Differs from data-platform-lab: the v1 model definitions are frozen literals rather than built
  from curation and serving code, and `data_platform_lakehouse.archive` registers them through
  a loader on the first lookup, as the lab's package root does for its own; nothing is registered
  at import. With no version 2 parser registered yet, a schema version 2 manifest is refused as an
  invalid v1 manifest.
- Kept from data-platform-lab: canonical manifest bytes and identities, the `catalog/v1`,
  `catalog/v2` and `parquet/v1` keys, the budgets, the `publish_catalogue` report, the
  `.research-` temporary files, every message, the v1 family names, `DiogoRibeiro7/data` and the
  definitions' Gold relations; `tests/test_lab_compatibility_archive.py` freezes them.

<!-- L3 Silver curation: curation.generic, curation.cli -->

- Added: `curation.generic`, generic Silver curation: v1 recipes planned against a pinned
  inventory, the reviewed JSON-stat, World Bank and SDMX-CSV adapters, the quality gates, and
  `curate`, which writes content-addressed Parquet and an immutable batch manifest with DuckDB
  (the `duckdb` extra, imported on first use); `curation.cli`, the curation command;
  `docs/generic-silver-curation.md` and the pilot recipe `configs/generic-silver-pilot.json`.
- Differs from data-platform-lab: the command is a module, run with `python -m`; there is no
  console script.
- Kept from data-platform-lab: the recipe format and `recipe_sha256`, every message, the SQL sent
  to DuckDB, the staging files, the receipt and manifest keys and their order, manifest identities
  and the `parquet/` and `manifests/` layout, `DiogoRibeiro7/data`, the program name
  `data-platform-lab generic-curate` and the default cache `~/.cache/dpl/raw`;
  `tests/test_lab_compatibility_curation.py` freezes them, the Parquet bytes under DuckDB 2.0.1.

<!-- L4 generic v2 archive: archive.generic, archive.cli and the manifest-parser loader -->

- Added: `archive.generic`, schema version 2 catalogue manifests for generic Silver batches
  (`prepare_generic_manifest`, `from_generic` and `parse_generic_manifest`), which bind a curated
  batch to its trusted inputs, recheck its Parquet in DuckDB (the `duckdb` extra, imported on
  first use) and attribute every source; `archive.cli`, the archive command (`list`, `search`,
  `load`, `archive-generic`) and the tables through which higher layers register operations; the
  loader in `data_platform_lakehouse.archive` that registers the version 2 parser on the first
  lookup, so a schema version 2 manifest is parsed as one; and `docs/generic-research-archive.md`.
- Differs from data-platform-lab: the command is a module, run with `python -m`; there is no
  console script. The lakehouse registers none of the lab's other operations (`models`,
  `archive-gdp`, `archive-ons`, `resolve`), and `--include-partitioned` needs the partitioned
  archive (L5).
- Kept from data-platform-lab: v2 manifest bytes, key order and identities, the `vintage_sha256`
  binding, the pinned metadata URLs, every message, the command's options, exit statuses and JSON
  output, its default cache `~/.cache/data-platform-lab/research`, and `DiogoRibeiro7/data`;
  `tests/test_lab_compatibility_generic_archive.py` freezes them, the curated Parquet under
  DuckDB 2.0.1.

<!-- L5 partitioned v3 archive: archive.partitioned, archive.partitioned_cli -->

- Added: `archive.partitioned`, schema version 3 partitioned catalogues: shards staged in a
  disk-backed DuckDB workspace (the `duckdb` extra, imported on first use), bisected to a byte
  budget and checked against the original rows, published with the catalogue last, and loaded
  by partition value through `PartitionCatalog`; `archive.partitioned_cli`, the partitioned-data
  command; `docs/partitioned-research-archive.md`; and `tests/test_archive_s3_live.py`, an opt-in
  test over a disposable S3-compatible service (`DPL_LAKEHOUSE_S3_LIVE=1`). The archive
  command's `--include-partitioned` now lists and searches partitioned tables.
- Differs from data-platform-lab: the command is a module, run with `python -m`; there is no
  console script. The live S3 test uses the generic fixture instead of the lab's ONS fixture,
  and no CI job runs it yet.
- Kept from data-platform-lab: `_set_hash`, the `catalog/v3` keys, catalogue and partition-set
  identities, shard boundaries and bisection, the SQL and DuckDB settings, the staging file
  names, the publication and `load` reports, every message, the program name
  `data-platform-lab partitioned-data` and the default cache
  `~/.cache/data-platform-lab/research`; `tests/test_lab_compatibility_partitioned.py` freezes
  them, shard digests under DuckDB 2.0.1.

<!-- L6 Iceberg: iceberg.catalog, iceberg.store -->
- Added `data_platform_lakehouse.iceberg.catalog` (`IcebergCatalogConfig`, `build_catalog`; the
  `iceberg` extra) and `data_platform_lakehouse.iceberg.store` (`IcebergTableStore`), copied
  byte-for-byte from the lab's `iceberg/catalog.py` and `iceberg/store.py`, with
  `docs/iceberg-analytical-tables.md`.
- Added the Iceberg integration workflow: a round trip through the SQL catalogue on a disposable
  PostgreSQL 18.6 container and the warehouse on a disposable Garage v2.3.0 container, with
  neutral names and per-run keys; the same test runs offline against SQLite in every CI run.
- Differs from data-platform-lab: the lab's smoke command (`iceberg/cli.py`), with its local
  defaults, and its package re-exports stay in the lab; `data_platform_lakehouse.iceberg`
  imports nothing.
- Kept from data-platform-lab: the arguments `build_catalog` passes to PyIceberg's
  `load_catalog` (the `postgresql+psycopg://` rewrite, the `s3.*` properties and the `garage`
  default region), the identifier checks and every error message, frozen in
  `tests/test_lab_compatibility_iceberg.py`.

<!-- L7 export and pinned source (after connectors v0.2.0): parquet.export, archive.source -->
