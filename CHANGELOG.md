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

<!-- L4 generic v2 archive: archive.generic, archive.cli and the manifest-parser loader -->

<!-- L5 partitioned v3 archive: archive.partitioned, archive.partitioned_cli -->

<!-- L6 Iceberg: iceberg.catalog, iceberg.store -->

<!-- L7 export and pinned source (after connectors v0.2.0): parquet.export, archive.source -->
