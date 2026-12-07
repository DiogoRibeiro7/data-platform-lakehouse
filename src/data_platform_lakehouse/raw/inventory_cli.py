"""Audit canonical raw mirror coverage without modifying storage."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Mapping
from pathlib import Path

from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError

from data_platform_lakehouse.raw.cli import open_registry_mirror
from data_platform_lakehouse.raw.inventory import read_inventory, reconcile


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Emit a pinned coverage report; return nonzero for incomplete or failed audits."""
    parser = argparse.ArgumentParser(prog="data-platform-lab raw-inventory")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--r2-bucket")
    parser.add_argument("--r2-endpoint")
    parser.add_argument("--verify-bytes", action="store_true")
    args = parser.parse_args(argv)
    settings = os.environ if environ is None else environ
    try:
        inventory = read_inventory(args.manifest, args.catalog, expected_commit=args.commit)
        mirror = open_registry_mirror(
            args.r2_bucket, args.r2_endpoint, settings, root=default_root(environ)
        )
        report = reconcile(inventory, mirror, verify_bytes=args.verify_bytes)
    except ConfigurationError as error:
        parser.exit(3, error.summary())
    except Exception:
        parser.exit(1, "Inventory audit failed; check pinned inputs and private mirror access.\n")
    print(json.dumps(report, sort_keys=True))
    if report["complete"] is not True:
        parser.exit(2, "Registry mirror coverage is incomplete; inspect the JSON report.\n")


if __name__ == "__main__":
    main()
