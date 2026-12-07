"""Resolve trusted raw registry pins from a private R2 mirror or offline cache."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Callable, Mapping
from functools import cache
from pathlib import Path

from data_platform_connectors.object_storage.roles import StorageRole, resolve_object_store
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_core.config.environment import default_root

from data_platform_lakehouse.raw.extensions import contract_resolver
from data_platform_lakehouse.raw.mirror import RawMirror, RawPin, RawResolver


def open_registry_mirror(
    bucket: str | None,
    endpoint: str | None,
    settings: Mapping[str, str],
    *,
    root: Path | None = None,
    allow_legacy_credentials: bool = True,
) -> S3BlobStore:
    """Construct the explicitly selected registry mirror with the ``raw-mirror-read`` role.

    The mirror is independent of the curated archive: it has its own bucket, endpoint and
    read-only key pair (``DPL_MIRROR_*``). There is no ambient or upstream fallback.
    """
    return resolve_object_store(
        StorageRole.RAW_MIRROR_READ,
        environ=settings,
        root=root,
        bucket=bucket,
        endpoint=endpoint,
        allow_legacy_credentials=allow_legacy_credentials,
    ).open()


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Resolve one pin or a batch of canonical research contracts."""
    parser = argparse.ArgumentParser(prog="data-platform-lab raw-data")
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--sha256")
    selection.add_argument("--contract", type=Path, action="append")
    parser.add_argument("--size-bytes", type=int)
    parser.add_argument("--workspace", type=Path)
    parser.add_argument("--backend", choices=("offline", "r2"), default="offline")
    parser.add_argument("--cache-root", type=Path, default=Path.home() / ".cache/dpl/raw")
    parser.add_argument("--r2-bucket")
    parser.add_argument("--r2-endpoint")
    args = parser.parse_args(argv)
    if args.contract is not None:
        if args.workspace is None or args.size_bytes is not None:
            parser.error("--contract requires --workspace and excludes --size-bytes.")
    elif args.size_bytes is None or args.workspace is not None:
        parser.error("--sha256 requires --size-bytes and excludes --workspace.")
    settings = os.environ if environ is None else environ
    factory: Callable[[], RawMirror] | None = None
    if args.backend == "offline":
        if args.r2_bucket is not None or args.r2_endpoint is not None:
            parser.error("R2 location settings require --backend r2.")
    else:

        @cache
        def open_mirror() -> RawMirror:
            return open_registry_mirror(
                args.r2_bucket, args.r2_endpoint, settings, root=default_root(environ)
            )

        factory = open_mirror
    # A missing registration is a wiring error: fail loudly, outside the sanitised handler.
    resolve_contracts = contract_resolver() if args.contract is not None else None
    try:
        resolver = RawResolver(args.cache_root, mirror_factory=factory)
        if resolve_contracts is not None:
            workspace = args.workspace
            assert isinstance(workspace, Path)  # Validated by argparse above.
            result = resolve_contracts(resolver, tuple(args.contract), workspace)
        else:
            size_bytes = args.size_bytes
            assert isinstance(size_bytes, int)  # Validated by argparse above.
            result = resolver.resolve(RawPin(args.sha256, size_bytes)).describe()
    except Exception:
        # Never echo credential-bearing SDK errors. No upstream fallback exists.
        parser.exit(1, "Raw resolution failed; check the trusted pin, cache and mirror access.\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    # Run as a script, this file is ``__main__``: a second module object. Registrations
    # target the importable module, so run that module's ``main``.
    from data_platform_lakehouse.raw.cli import main as _main

    _main()
