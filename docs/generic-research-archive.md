# Publish and reuse generic Silver tables

The shared research archive supports self-describing generic Silver batches
in addition to the original GDP and ONS model families. Generic manifests
are stored under `catalog/v2/<sha256>.json`; existing v1 manifests remain
unchanged. Both use the same content-addressed `parquet/v1/<sha256>.parquet`
objects in one curated archive: a local directory, or an S3-compatible bucket
under the `research/curated` key prefix of the curated storage roles. This is
a persistent object-store catalogue, not a new database or mutable latest pointer.
Older clients can continue reading v1; upgrade to discover v2.

## Preview and publish

First run [generic Silver curation](generic-silver-curation.md). Retain its
exact `manifest_sha256`, local output root, original reviewed recipe,
independent expected inventory and canonical registry catalogue at the
selected registry commit.

```bash
common=(
  --work-root /path/to/private-silver
  --curation-manifest-sha256 "$CURATION_MANIFEST_SHA256"
  --recipe configs/generic-silver-pilot.json
  --inventory-manifest /path/to/private-work/expected-mirror.json
  --registry-catalog /path/to/data/datasets/catalog.json
  --registry-commit "$COMMIT"
)
python -m data_platform_lakehouse.archive.cli archive-generic "${common[@]}"
python -m data_platform_lakehouse.archive.cli archive-generic "${common[@]}" \
  --backend r2 --apply
```

There is no console script: run the module. Its options, messages and JSON
output are those of the `data-platform-lab research-data` command it was
extracted from.

The preview opens no remote storage. It binds the receipt to the independent
inventory, recipe and catalogue, checks redistribution metadata, verifies
every local Parquet digest and rechecks the physical schema, row count,
nullability, finite values and natural grain. Publication to R2 uses the
`curated-publish` storage role of `data_platform_connectors.object_storage.roles`,
with the curated archive's own bucket and writer key pair, not the raw mirror's
read-only key pair. For a local archive use `--backend local --archive-root PATH --apply`.

Publication uses the existing immutable write/read-back checks; the complete
catalogue is written last. Matching artifacts are reused across batches.
An interrupted publication may leave unreferenced valid Parquet objects
but cannot advertise an incomplete new batch. Use one controlled writer.
No upstream request, database write or automatic refresh occurs.

## Discover and resolve

```bash
python -m data_platform_lakehouse.archive.cli search --backend r2 --query city_population
python -m data_platform_lakehouse.archive.cli load --backend r2 \
  --dataset-id house-techno.city_population \
  --catalog-sha256 "$CATALOG_SHA256" --parquet-sha256 "$PARQUET_SHA256"
```

Search returns exact catalogue and artifact hashes, source identity,
original provider, licence and pinned metadata URL, typed schema,
nullability, natural grain, row count, engine and curation provenance.
Generic models do not infer units, year coverage or geographical dimensions
from column names. A named model does not assert availability until archived.

Article contracts (`article-data.json`) and their `resolve` operation
belong to a higher layer, which registers it with this command; they work
for both generic and fixed-model tables. Column projections are checked
against the exact archived schema before reading Parquet. Subsequent
offline resolution verifies the cached manifest and bytes without network
access. No silent source fallback is allowed.

The existing 64 MiB per artifact, 1 MiB per catalogue and combined 1000
catalogue discovery bounds still apply. Larger tables can use the separate [partitioned archive](partitioned-research-archive.md). The archive is a trusted, private publication boundary;
fingerprints verify bytes, not source authenticity. Keep reviewed registry
inputs and local curation evidence. Hosted execution requires operator
credentials and remains separate from local tests.
