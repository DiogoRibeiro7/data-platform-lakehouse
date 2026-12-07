# Partitioned research datasets

Large generic Silver tables no longer need to fit inside one 64 MiB archive
object. A versioned partition catalogue (`catalog/v3/<sha256>.json`) uses the
same private curated archive and verified cache as the v1/v2 research clients.
Parquet shards remain bounded to at most 64 MiB and are deduplicated by SHA-256
under the existing `parquet/v1/<sha256>.parquet` keys. No source provider,
GitHub raw download, new bucket or database is required.

## Prepare and publish

First create a successful local generic Silver batch using the
[existing curation pipeline](generic-silver-curation.md). Keep the original
Parquet, curation manifest, independent recipe and registry inventory. Select
one nonnullable integer column per table (for example a year) and a private
scratch directory with enough disk space for the source, typed staging,
sort/spill and compressed shards. The partitioner verifies the original file
in bounded chunks, uses a disk-backed DuckDB workspace with a 512 MB engine
memory budget, and writes deterministic ordered shards. Large groups are
split by row count and bisected again if the compressed shard is too large.

```bash
common=(
  --work-root "$SILVER_ROOT"
  --curation-manifest-sha256 "$CURATION_MANIFEST_SHA256"
  --recipe configs/generic-silver-pilot.json
  --inventory-manifest "$EXPECTED_MIRROR"
  --registry-catalog "$REGISTRY_CATALOG"
  --registry-commit "$COMMIT"
  --partition house-techno.city_population=census_year
  --partition nypd-history.murders_year=year
  --scratch-root "$PRIVATE_SCRATCH"
)
# Preview performs local staging and verification but no archive writes.
python -m data_platform_lakehouse.archive.partitioned_cli archive "${common[@]}"
# Explicit publication, with the curated archive's writer credentials.
python -m data_platform_lakehouse.archive.partitioned_cli archive "${common[@]}" \
  --backend r2 --apply
```

There is no console script: run the module. Its usage, messages and JSON
output are those of the `data-platform-lab partitioned-data` command it was
extracted from.

For local archives use `--backend local --archive-root PATH --apply`.
The original curation receipt and attribution are embedded in the v3
manifest. Every shard is checked for its partition value and row count;
the union of shards must match every original row (two-way multiset
comparison), and the source digest is verified again. Publish checks
all local shards and existing destination bytes before writing, verifies
remote bytes after each write, and publishes the manifest last. Use one
controlled writer; orphaned valid shards can survive an interrupted
publication. Preview and apply both create and clean temporary local files.

## Selectively resolve exact versions

```bash
python -m data_platform_lakehouse.archive.partitioned_cli search --backend r2 \
  --query city_population
python -m data_platform_lakehouse.archive.partitioned_cli load --backend r2 \
  --dataset-id house-techno.city_population \
  --catalog-sha256 "$CATALOG_SHA256" \
  --partition-set-sha256 "$PARTITION_SET_SHA256" \
  --partition-value 2000 --partition-value 2010
```

Every requested value must exist. Omit partition values to select all
shards. The output supplies the exact local file paths, SHA-256, byte and
row counts, schema and selected partition values. Pass only those paths
to a Parquet-capable client (e.g. DuckDB's `read_parquet` with a list of
paths). Repeat the same request with `--backend offline` to verify and
reuse cached files without network access. No remote fallback repairs
a corrupt local shard. Discovery does not download the data shards.

Single-file v1/v2 catalogues and `article-data.json` contracts are unchanged.
The partition client uses a distinct partition-set fingerprint, not a fake
single-file Parquet hash; the archive command's `list` and `search`
(`python -m data_platform_lakehouse.archive.cli`) accept
`--include-partitioned` for combined discovery.

## Bounds and scope

The whole logical table can exceed 64 MiB, but each shard remains at most
64 MiB, each batch at most 1024 shards, each catalogue at most 1 MiB, and
discovery at most 1000 partition catalogues. Default row target is 250,000
(adjustable with `--rows-per-shard`); `--max-shard-bytes` may reduce the
per-file limit. A single oversized row, too many distinct partition values,
insufficient scratch space or a manifest beyond its budget fails closed.
Choose a useful low-cardinality partition key. DuckDB's memory setting is
an engine budget, not a hard process RSS limit.

This implementation partitions an existing local curated Parquet batch;
it does not yet write provider-specific transforms directly into
partitions, support multi-column/string partitions, or integrate v3 pins
into article contracts. Raw data and generic bulk tables remain in object
storage, not in a database. Hosted publication requires an explicit operator run.
