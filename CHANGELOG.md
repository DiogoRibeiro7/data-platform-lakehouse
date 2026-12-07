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

<!-- L2 archive core: archive.registry, archive.catalogue, archive.models_v1 and its loader -->

<!-- L3 Silver curation: curation.generic, curation.cli -->

<!-- L4 generic v2 archive: archive.generic, archive.cli and the manifest-parser loader -->

<!-- L5 partitioned v3 archive: archive.partitioned, archive.partitioned_cli -->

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
