"""Discover, archive and reuse immutable analytical data across articles."""

from __future__ import annotations

import argparse
import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, TypeVar

from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.roles import (
    CURATED_PREFIX,
    StorageRole,
    resolve_object_store,
)
from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.storage.store import BlobStore

from data_platform_lakehouse.archive import registry
from data_platform_lakehouse.archive.catalogue import (
    Candidate,
    DataCatalog,
    DatasetPin,
    ResearchDataError,
    canonical,
    parse_manifest,
    publish_catalogue,
    sha256,
)
from data_platform_lakehouse.archive.generic import from_generic

__all__ = [
    "CURATED_PREFIX",
    "ArchiveSource",
    "CatalogQuery",
    "Report",
    "main",
    "register_archive_source",
    "register_catalog_query",
    "register_report",
]

Report = Callable[[], dict[str, object]]
"""An operation that prints a report without opening any archive, such as ``models``."""

ArchiveSource = Callable[
    [argparse.ArgumentParser, argparse.Namespace],
    tuple[dict[str, Any], tuple[Candidate, ...]],
]
"""Check the selected inputs, then return a catalogue manifest and its verified candidates."""

CatalogQuery = Callable[
    [argparse.ArgumentParser, argparse.Namespace], Callable[[DataCatalog], dict[str, object]]
]
"""Validate the selected inputs before storage opens; the result then reads the catalogue."""

# Operations that need higher layers (domain models, deployments, article contracts) are
# registered by those layers. ``main`` loads the registrations before building its parser.
_BUILT_IN = ("list", "search", "archive-generic", "load")
_REPORTS: dict[str, Report] = {}
_ARCHIVE_SOURCES: dict[str, ArchiveSource] = {}
_CATALOG_QUERIES: dict[str, CatalogQuery] = {}
_Operation = TypeVar("_Operation")


def _register(table: dict[str, _Operation], name: str, operation: _Operation) -> None:
    """Add one named operation; the same operation again is a no-op, any clash an error."""
    tables: tuple[dict[str, Any], ...] = (_REPORTS, _ARCHIVE_SOURCES, _CATALOG_QUERIES)
    if name in _BUILT_IN or any(name in other for other in tables if other is not table):
        raise registry.RegistryError(f"Research operation {name} is already defined.")
    if table.setdefault(name, operation) != operation:
        raise registry.RegistryError(f"Research operation {name} is already registered.")


def register_report(name: str, report: Report) -> None:
    """Offer ``name`` as an operation that prints ``report()``; it is listed first."""
    _register(_REPORTS, name, report)


def register_archive_source(name: str, source: ArchiveSource) -> None:
    """Offer ``name`` as an archival operation, listed before ``archive-generic``.

    The manifest ``source`` returns is previewed, or with ``--apply`` published, exactly like
    the built-in generic archive.
    """
    _register(_ARCHIVE_SOURCES, name, source)


def register_catalog_query(name: str, query: CatalogQuery) -> None:
    """Offer ``name`` as a catalogue read operation, listed after ``load``."""
    _register(_CATALOG_QUERIES, name, query)


def _archive_generic(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    """Bind a generic curation manifest to its trusted inputs and recheck its Parquet."""
    if not all(
        (
            args.work_root,
            args.curation_manifest_sha256,
            args.recipe,
            args.inventory_manifest,
            args.registry_catalog,
            args.registry_commit,
        )
    ):
        parser.error("Select the generic curation manifest and exact trusted inputs.")
    return from_generic(
        root=args.work_root,
        manifest_sha256=args.curation_manifest_sha256,
        recipe=args.recipe,
        inventory_manifest=args.inventory_manifest,
        registry_catalog=args.registry_catalog,
        registry_commit=args.registry_commit,
    )


def _store(
    args: argparse.Namespace,
    settings: Mapping[str, str],
    *,
    write: bool,
    root: Path | None = None,
    allow_legacy_credentials: bool = True,
    allow_legacy_locations: bool = True,
) -> BlobStore | None:
    """Construct an explicit archive backend, with no database or provider fallback.

    R2 reads use the ``curated-read`` role and writes the ``curated-publish`` role; see
    :mod:`data_platform_connectors.object_storage.roles` for names, precedence and legacy aliases.
    """
    if args.backend == "offline":
        if write:
            raise ResearchDataError("Select an explicit local or R2 archive for publication.")
        return None
    if args.backend == "local":
        if args.archive_root is None or (not write and not args.archive_root.is_dir()):
            raise ResearchDataError("Select an existing local archive for reads.")
        return LocalBlobStore(args.archive_root)
    resolved = resolve_object_store(
        StorageRole.CURATED_PUBLISH if write else StorageRole.CURATED_READ,
        environ=settings,
        root=root,
        bucket=args.r2_bucket,
        endpoint=args.r2_endpoint,
        allow_legacy_credentials=allow_legacy_credentials,
        allow_legacy_locations=allow_legacy_locations,
    )
    return resolved.open()


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    """Preview archival locally by default; only --apply writes an archive."""
    registry.COMMANDS.load()
    sources: dict[str, ArchiveSource] = {**_ARCHIVE_SOURCES, "archive-generic": _archive_generic}
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "operation",
        choices=(*_REPORTS, "list", "search", *sources, "load", *_CATALOG_QUERIES),
    )
    parser.add_argument("--backend", choices=("offline", "local", "r2"), default="offline")
    parser.add_argument("--archive-root", type=Path)
    parser.add_argument(
        "--cache-root", type=Path, default=Path.home() / ".cache/data-platform-lab/research"
    )
    parser.add_argument("--r2-bucket")
    parser.add_argument("--r2-endpoint")
    parser.add_argument("--query")
    parser.add_argument("--include-partitioned", action="store_true")
    parser.add_argument("--dataset-id")
    parser.add_argument("--catalog-sha256")
    parser.add_argument("--parquet-sha256")
    parser.add_argument("--column", action="append", default=[])
    parser.add_argument("--contract", type=Path)
    parser.add_argument("--sources", type=Path)
    parser.add_argument("--handoff-dir", type=Path)
    parser.add_argument("--work-root", type=Path)
    parser.add_argument("--prepared-receipt", type=Path)
    parser.add_argument("--vintage-sha256")
    parser.add_argument("--registry-commit")
    parser.add_argument("--source-sha256")
    parser.add_argument("--curation-manifest-sha256")
    parser.add_argument("--recipe", type=Path)
    parser.add_argument("--inventory-manifest", type=Path)
    parser.add_argument("--registry-catalog", type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    settings = os.environ if environ is None else environ
    root = default_root(environ)
    if args.include_partitioned and args.operation not in ("list", "search"):
        parser.error("--include-partitioned is only for list or search.")
    if args.apply and args.operation not in sources:
        parser.error("--apply is only for verified archival operations.")
    try:
        if args.operation in _REPORTS:
            result: dict[str, object] = _REPORTS[args.operation]()
        elif args.operation in sources:
            manifest, candidates = sources[args.operation](parser, args)
            raw = canonical(manifest)
            identity = sha256(raw)
            if args.apply:
                store = _store(args, settings, write=True, root=root)
                assert store is not None
                result = publish_catalogue(store, manifest, candidates)
            else:
                result = {
                    "operation": "archive_plan",
                    "writes": False,
                    "catalog_sha256": identity,
                    "vintage_sha256": manifest["vintage_sha256"],
                    "tables": [entry.describe() for entry in parse_manifest(raw, identity)],
                }
        else:
            # Validate explicit pins before opening storage or populating any cache.
            if args.operation in _CATALOG_QUERIES:
                query = _CATALOG_QUERIES[args.operation](parser, args)
            elif args.operation == "load":
                if not all((args.dataset_id, args.catalog_sha256, args.parquet_sha256)):
                    parser.error("Select the exact dataset, catalogue and artifact SHA-256.")
                pin = DatasetPin(
                    args.dataset_id,
                    args.catalog_sha256,
                    args.parquet_sha256,
                    tuple(args.column),
                )
                pin.validate()
            archive = _store(args, settings, write=False, root=root)
            catalog = DataCatalog(args.cache_root, store=archive)
            if args.operation in ("list", "search"):
                if args.operation == "search" and (not args.query or not args.query.strip()):
                    parser.error("Supply a nonempty --query.")
                if args.operation == "list":
                    datasets = catalog.list()
                else:
                    datasets = catalog.search(args.query)
                discovered = [entry.describe() for entry in datasets]
                if args.include_partitioned:
                    from data_platform_lakehouse.archive.partitioned import PartitionCatalog  # type: ignore[import-not-found]

                    partitions = PartitionCatalog(args.cache_root, store=archive)
                    if args.operation == "list":
                        partitioned = partitions.list()
                    else:
                        partitioned = partitions.search(args.query)
                    discovered.extend(entry.describe() for entry in partitioned)
                result = {"datasets": discovered}
            elif args.operation == "load":
                result = catalog.load(pin).describe()
            else:
                result = query(catalog)
    except ConfigurationError as error:
        parser.exit(2, error.summary())
    except Exception:
        # Remote driver errors may contain credential-bearing values.
        parser.exit(
            1, "Research data operation failed; check exact pins, model and archive access.\n"
        )
    print(canonical(result).decode("utf-8"), end="")


if __name__ == "__main__":
    # Run as a script, this file is ``__main__``: a second module object. Registrations
    # target the importable module, so run that module's ``main``.
    from data_platform_lakehouse.archive.cli import main as _main

    _main()
