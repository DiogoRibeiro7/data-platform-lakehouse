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

<!-- L3 Silver curation: curation.generic, curation.cli -->

<!-- L4 generic v2 archive: archive.generic, archive.cli and the manifest-parser loader -->

<!-- L5 partitioned v3 archive: archive.partitioned, archive.partitioned_cli -->

<!-- L6 Iceberg: iceberg.catalog, iceberg.store -->

<!-- L7 export and pinned source (after connectors v0.2.0): parquet.export, archive.source -->
