"""Run declarative Silver curation from canonical raw cache or R2."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping
from functools import cache
from pathlib import Path

from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError

from data_platform_lakehouse.curation.generic import curate, read_plan
from data_platform_lakehouse.raw.cli import open_registry_mirror
from data_platform_lakehouse.raw.inventory import read_inventory
from data_platform_lakehouse.raw.mirror import RawMirror, RawResolver


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Validate all recipes and resolve only the pinned local or mirrored data."""
    parser = argparse.ArgumentParser(prog="data-platform-lab generic-curate")
    parser.add_argument("--recipe", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--output-root", type=Path)
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--backend", choices=("offline", "r2"), default="offline")
    parser.add_argument("--cache-root", type=Path, default=Path.home() / ".cache/dpl/raw")
    parser.add_argument("--r2-bucket")
    parser.add_argument("--r2-endpoint")
    args = parser.parse_args(argv)
    if not args.plan and args.output_root is None:
        parser.error("Select an output root for curation.")
    if args.backend == "offline" and (args.r2_bucket is not None or args.r2_endpoint is not None):
        parser.error("R2 location settings require --backend r2.")
    settings = os.environ if environ is None else environ

    @cache
    def open_mirror() -> RawMirror:
        return open_registry_mirror(
            args.r2_bucket, args.r2_endpoint, settings, root=default_root(environ)
        )

    try:
        inventory = read_inventory(args.manifest, args.catalog, expected_commit=args.commit)
        plan = read_plan(args.recipe, inventory)
        if args.plan:
            result: dict[str, object] = {
                "writes": False,
                "registry_commit": inventory.commit,
                "recipe_sha256": plan.recipe_sha256,
                "tables": [table.dataset_id for table in plan.tables],
            }
        else:
            output_root = args.output_root
            assert isinstance(output_root, Path)
            resolver = RawResolver(
                args.cache_root, mirror_factory=open_mirror if args.backend == "r2" else None
            )
            result = curate(plan, resolver, output_root)
    except ConfigurationError as error:
        parser.exit(2, error.summary())
    except Exception:
        parser.exit(1, "Curation failed; check recipe, input integrity, schema and output root.\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
