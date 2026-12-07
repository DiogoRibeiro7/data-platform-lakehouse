"""Operate the shared partitioned Parquet archive with explicit immutable pins."""

from __future__ import annotations

import argparse
import os
import tempfile
from collections.abc import Mapping
from pathlib import Path

from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError

from data_platform_lakehouse.archive.catalogue import MAX_ARTIFACT, canonical, sha256
from data_platform_lakehouse.archive.cli import _store
from data_platform_lakehouse.archive.generic import prepare_generic_manifest
from data_platform_lakehouse.archive.partitioned import (
    DEFAULT_ROWS,
    MAX_SOURCE_BYTES,
    PartitionCatalog,
    parse_partitioned,
    prepare_partitioned,
    publish_partitioned,
)


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Preview partition publication locally; use explicit apply for archive writes."""
    parser = argparse.ArgumentParser(prog="data-platform-lab partitioned-data", allow_abbrev=False)
    parser.add_argument("operation", choices=("archive", "list", "search", "load"))
    parser.add_argument("--backend", choices=("offline", "local", "r2"), default="offline")
    parser.add_argument("--archive-root", type=Path)
    parser.add_argument(
        "--cache-root", type=Path, default=Path.home() / ".cache/data-platform-lab/research"
    )
    parser.add_argument("--r2-bucket")
    parser.add_argument("--r2-endpoint")
    parser.add_argument("--work-root", type=Path)
    parser.add_argument("--curation-manifest-sha256")
    parser.add_argument("--recipe", type=Path)
    parser.add_argument("--inventory-manifest", type=Path)
    parser.add_argument("--registry-catalog", type=Path)
    parser.add_argument("--registry-commit")
    parser.add_argument("--partition", action="append", default=[], metavar="TABLE=COLUMN")
    parser.add_argument("--rows-per-shard", type=int, default=DEFAULT_ROWS)
    parser.add_argument("--max-shard-bytes", type=int, default=MAX_ARTIFACT)
    parser.add_argument("--scratch-root", type=Path)
    parser.add_argument("--query")
    parser.add_argument("--dataset-id")
    parser.add_argument("--catalog-sha256")
    parser.add_argument("--partition-set-sha256")
    parser.add_argument("--partition-value", type=int, action="append", default=[])
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    settings = os.environ if environ is None else environ
    root = default_root(environ)
    if args.apply and (args.operation != "archive" or args.backend == "offline"):
        parser.error("--apply requires archive and an explicit local or R2 backend.")
    try:
        if args.operation == "archive":
            if not all(
                (
                    args.work_root,
                    args.curation_manifest_sha256,
                    args.recipe,
                    args.inventory_manifest,
                    args.registry_catalog,
                    args.registry_commit,
                    args.partition,
                )
            ):
                parser.error("Select the exact verified Silver batch and partition columns.")
            selections: dict[str, str] = {}
            for selection in args.partition:
                table, separator, column = selection.partition("=")
                if not separator or not column or table in selections:
                    parser.error("Use a unique TABLE=COLUMN selection for each model.")
                selections[table] = column
            curation, plan = prepare_generic_manifest(
                root=args.work_root,
                manifest_sha256=args.curation_manifest_sha256,
                recipe=args.recipe,
                inventory_manifest=args.inventory_manifest,
                registry_catalog=args.registry_catalog,
                registry_commit=args.registry_commit,
                max_artifact_bytes=MAX_SOURCE_BYTES,
            )
            with tempfile.TemporaryDirectory(dir=args.scratch_root) as directory:
                manifest, paths = prepare_partitioned(
                    curation,
                    plan,
                    args.work_root,
                    Path(directory),
                    selections,
                    rows_per_shard=args.rows_per_shard,
                    max_bytes=args.max_shard_bytes,
                )
                raw = canonical(manifest)
                identity = sha256(raw)
                if args.apply:
                    store = _store(args, settings, write=True, root=root)
                    assert store is not None
                    result = publish_partitioned(store, manifest, paths)
                else:
                    result = {
                        "operation": "archive_plan",
                        "writes": False,
                        "catalog_sha256": identity,
                        "tables": [entry.describe() for entry in parse_partitioned(raw, identity)],
                    }
        else:
            catalog = PartitionCatalog(
                args.cache_root, store=_store(args, settings, write=False, root=root)
            )
            if args.operation == "load":
                if not all((args.dataset_id, args.catalog_sha256, args.partition_set_sha256)):
                    parser.error("Select the exact dataset, catalogue and partition-set hashes.")
                result = catalog.load(
                    args.dataset_id,
                    args.catalog_sha256,
                    args.partition_set_sha256,
                    values=tuple(args.partition_value),
                )
            elif args.operation == "search":
                if not args.query or not args.query.strip():
                    parser.error("Supply a nonempty --query.")
                result = {"datasets": [entry.describe() for entry in catalog.search(args.query)]}
            else:
                result = {"datasets": [entry.describe() for entry in catalog.list()]}
    except ConfigurationError as error:
        parser.exit(2, error.summary())
    except Exception:
        parser.exit(
            1, "Partitioned data operation failed; check exact pins, scratch space and archive.\n"
        )
    print(canonical(result).decode("utf-8"), end="")


if __name__ == "__main__":
    main()
