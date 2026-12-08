# Generic Silver curation

The reusable raw resolver and independent registry inventory now feed a
declarative typed Parquet pipeline. The frozen v1 GDP and ONS models are unchanged.
The generic pipeline does not fetch original providers or publish to a database
or object store. Publish its local success manifests through the [shared generic archive](generic-research-archive.md)
when the batch is ready for reuse. Version 1 catalogues of those models remain compatible.

## Prepare and run

Use the trusted registry checkout and expected inventory described in
[mirror reconciliation](raw-mirror-inventory.md). Install the package's
`duckdb` extra; in a checkout of this repository:

```bash
poetry sync --extras duckdb
```

The [pilot recipe](../configs/generic-silver-pilot.json) models two real
canonical files: the Detroit/Chicago city population table (16 rows) and
the NYPD annual historical table (79 rows). The latter retains the published
rates as printed, including source inconsistencies; curation never
recalculates them. Use a reviewed registry vintage containing both files.

```bash
common=(
  --recipe configs/generic-silver-pilot.json
  --manifest /path/to/private-work/expected-mirror.json
  --catalog /path/to/data/datasets/catalog.json
  --commit "$COMMIT"
)
python -m data_platform_lakehouse.curation.cli "${common[@]}" --plan
python -m data_platform_lakehouse.curation.cli "${common[@]}" \
  --backend r2 --output-root /path/to/private-silver
python -m data_platform_lakehouse.curation.cli "${common[@]}" \
  --backend offline --output-root /path/to/private-silver
```

There is no console script: run the module. Its usage and messages are those
of the `data-platform-lab generic-curate` command it was extracted from.

Use the read-only mirror credentials documented in
[raw registry mirror](raw-registry-mirror.md). The default backend is offline.
Plan mode validates the entire recipe against the selected inventory without
constructing a storage or DuckDB client or writing files.

## Recipe v1

A recipe contains a schema version and a nonempty array of table models.
Each table supplies a unique namespaced dataset ID, one or more exact
canonical registry paths, one input format, ordered columns with allowlisted
types and explicit nullability, a nonnullable natural grain and optional
positive expected row count. Multiple files of the same model are appended.
No arbitrary SQL, remote URLs, extensions to install or implicit source
discovery are accepted.

Supported formats: UTF-8 comma-separated CSV (including gzip-compressed
CSV), flat JSON record arrays, newline-delimited JSON and Parquet.
CSV headers and Parquet schemas must match the declared columns exactly.
JSON uses the declared fields as a projection; unselected fields are not
retained and absent fields are null subject to nullability checks.
DuckDB's explicit typed readers handle conversions; recipe authors must
review types and source-specific missing-value semantics. Empty CSV fields
are interpreted according to DuckDB's default null handling.

Reviewed adapters flatten provider responses into typed rows before
the same reader and quality gates run:

- `jsonstat`: a JSON-stat 2.0 dataset (Eurostat API). Columns are the
  dimension ids in order, then `value` and `status`. One row per cell that
  has a value or a status, cells addressed row-major as the format defines.
- `worldbank-json`: one complete World Bank API v2 page. Columns are fixed:
  `indicator_id, indicator, country_id, country, countryiso3code, date,
  value, unit, obs_status, decimal`. Multi-page responses are refused.
- `sdmx-csv`: SDMX-CSV with labels (OECD Data Explorer). The rule is the
  header's spelling: every column whose name is an upper-case identifier is
  kept (`REF_AREA`, `TIME_PERIOD`, `OBS_VALUE`, and also `STRUCTURE_NAME`,
  which holds text), and every other column ("Reference area", "Measure")
  is dropped. The recipe must declare every kept column, in file order.

- `xlsx-flat`: one explicitly named visible worksheet in an ordinary XLSX
  workbook. Add `"sheet": "Full data"` (the exact worksheet name) to the
  table recipe; it is not allowed for other formats. Row one must match
  the ordered column names exactly. Literal shared/inline text, numeric
  and Boolean cells are supported; formatting is not interpreted.
  Completely empty rows are omitted, and blank cells within retained
  rows stay null. Missing measures are never converted to zeros. No
  formulas (including cached formula results), errors, merged cells,
  date/timestamp conversion, external worksheet links or cross-sheet
  joins are supported. The reader opens no network connection, never
  extracts ZIP members, refuses DTDs and limits the workbook and each
  selected XML part to 64 MiB. This is intentionally a bounded flat
  worksheet adapter, not a general spreadsheet engine.

Adapters convert each field to its declared type and fail on anything
ambiguous: integer text is parsed exactly, non-finite numbers are refused,
JSON objects with repeated keys are refused, JSON-stat category positions
must be exactly `0..size-1` and sparse cell keys canonical positions, and a
World Bank page must be page 1 of 1 with every record present (page counts
may be integers or decimal text). Wide/pivoted XLSX, other ZIP archives,
nested structures and domain-specific joins or reshaping still require
separate reviewed adapters. The selected worksheet is bound by the exact
recipe SHA-256; existing catalogue and receipt schemas remain unchanged.

## Evidence and quality

All selected bytes resolve through the existing SHA-256 verified raw cache.
Quality gates require the declared output schema, nonempty rows, optional
expected row count, nonnull required fields, finite floating-point values
and unique natural grain. Every Parquet output is checked for row counts
and two-way multiset equality against the typed source table.

Each batch stages files before publication. Successful artifacts are
content-addressed under `parquet/<sha256>.parquet`. A complete manifest under
`manifests/<sha256>.json` records the exact registry commit, inventory and
recipe hashes, engine version, source paths and hashes, output schema,
grain, counts and artifact identity. No credentials or absolute paths are
recorded. Matching immutable files are reused; conflicting bytes fail.
Use a trusted private filesystem supporting hard links. Batch manifests
are published last; orphaned valid artifacts after a failed publication
are safe to retain. The pipeline is local; use the separate explicit archive command for hosted
publication. Partitioned output, distributed transactions and storage quotas
remain outside this version.

Same-engine replays are checked for byte identity in tests. Different
DuckDB versions can emit different Parquet bytes and therefore different
manifest identities. Keep the exact recipe, inventory and registry catalogue
with results to retain licensing and provenance.
