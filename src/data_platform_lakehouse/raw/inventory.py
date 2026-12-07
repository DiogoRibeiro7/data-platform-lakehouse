"""Read-only reconciliation of a trusted registry inventory against its R2 mirror."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, cast

from data_platform_core.storage.store import StoredObject
from dataexcept import StorageError

from data_platform_lakehouse.raw.mirror import RawDataError, RawMirror, RawPin, verify_raw_stream

_COMMIT = re.compile(r"[0-9a-f]{40}")
_DATASET = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_KEY = re.compile(r"sha256/[0-9a-f]{64}")
_MAX_DOCUMENT = 16 * 1024 * 1024
_GOOD = {"size_matched", "verified"}


class InventoryMirror(RawMirror, Protocol):
    """Read-only listing and streaming operations required by reconciliation."""

    def list_objects(self, prefix: str = "") -> list[StoredObject]: ...


@dataclass(frozen=True, slots=True)
class InventoryFile:
    """One canonical registry file; different files can share one raw object."""

    dataset_id: str
    path: str
    pin: RawPin


@dataclass(frozen=True, slots=True)
class Inventory:
    """Independent expected state produced from a trusted pinned registry checkout."""

    commit: str
    manifest_sha256: str
    catalog_sha256: str
    files: tuple[InventoryFile, ...]


def _mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise RawDataError("Expected an inventory JSON object.")
    return cast(dict[str, object], value)


def _dataset_id(value: object) -> str:
    if not isinstance(value, str) or _DATASET.fullmatch(value) is None:
        raise RawDataError("Invalid canonical dataset ID.")
    return value


def _document(path: Path) -> bytes:
    with path.open("rb") as stream:
        payload = stream.read(_MAX_DOCUMENT + 1)
    if len(payload) > _MAX_DOCUMENT:
        raise RawDataError("Inventory document exceeds the supported size.")
    return payload


def read_inventory(manifest: Path, catalog: Path, *, expected_commit: str) -> Inventory:
    """Validate expected mirror-format inventory and independent catalogue coverage.

    The caller must obtain both local documents from the same trusted registry
    checkout. A matching commit string alone is not proof of their provenance.
    """
    if _COMMIT.fullmatch(expected_commit) is None:
        raise RawDataError("Select an independently trusted full registry commit.")
    manifest_bytes = _document(manifest)
    catalog_bytes = _document(catalog)
    try:
        raw = _mapping(json.loads(manifest_bytes))
        canonical = _mapping(json.loads(catalog_bytes))
    except ValueError as exc:
        raise RawDataError("Invalid inventory or catalogue JSON.") from exc
    if (
        raw.get("commit") != expected_commit
        or raw.get("key_format") != "sha256/<sha256 of the file bytes>"
    ):
        raise RawDataError("Mirror inventory commit or key format does not match.")
    if type(canonical.get("schema_version")) is not int or canonical["schema_version"] != 1:
        raise RawDataError("Unsupported canonical catalogue version.")
    datasets = canonical.get("datasets")
    if not isinstance(datasets, list) or not datasets:
        raise RawDataError("Expected a nonempty canonical catalogue.")
    expected: set[str] = set()
    for entry in datasets:
        item = _mapping(entry)
        dataset = _dataset_id(item.get("id"))
        if dataset in expected or item.get("path") != f"datasets/{dataset}":
            raise RawDataError("Duplicate or inconsistent canonical catalogue entry.")
        expected.add(dataset)

    entries = raw.get("files")
    if not isinstance(entries, list) or not entries:
        raise RawDataError("Expected a nonempty inventory file list.")
    files: list[InventoryFile] = []
    paths: set[str] = set()
    sizes: dict[str, int] = {}
    for entry in entries:
        item = _mapping(entry)
        dataset = _dataset_id(item.get("dataset_id"))
        path = item.get("path")
        digest = item.get("sha256")
        size = item.get("bytes")
        if (
            not isinstance(path, str)
            or not path.startswith(f"datasets/{dataset}/")
            or any(part in {"", ".", ".."} for part in path.split("/"))
            or "\\" in path
            or any(ord(char) < 32 or ord(char) == 127 for char in path)
            or path in paths
            or not isinstance(digest, str)
            or not isinstance(size, int)
            or isinstance(size, bool)
        ):
            raise RawDataError("Invalid or duplicate canonical inventory file.")
        pin = RawPin(digest, size)
        if item.get("key") != pin.key:
            raise RawDataError("Inventory key does not match the pinned digest.")
        if sizes.setdefault(pin.key, size) != size:
            raise RawDataError("Conflicting sizes for the same content-addressed object.")
        paths.add(path)
        files.append(InventoryFile(dataset, path, pin))
    if {item.dataset_id for item in files} != expected:
        raise RawDataError("Inventory does not cover the exact canonical catalogue.")
    return Inventory(
        expected_commit,
        hashlib.sha256(manifest_bytes).hexdigest(),
        hashlib.sha256(catalog_bytes).hexdigest(),
        tuple(sorted(files, key=lambda item: item.path)),
    )


def _verify_object(mirror: InventoryMirror, pin: RawPin) -> str:
    """Classify a streamed read, keeping corruption distinct from transport errors."""
    try:
        with mirror.open_reader(pin.key) as (length, stream):
            if length != pin.size_bytes:
                return "size_mismatch"
            try:
                verify_raw_stream(stream, pin)
            except RawDataError:
                # The S3 adapter sanitizes exceptions escaping its reader context.
                return "checksum_mismatch"
    except FileNotFoundError:
        return "missing"
    except (OSError, StorageError):
        return "read_error"
    return "verified"


def reconcile(
    inventory: Inventory, mirror: InventoryMirror, *, verify_bytes: bool = False
) -> dict[str, object]:
    """Compare every distinct expected hash with R2 listing metadata and optional GETs.

    Listing-only results are explicitly not checksum attestations. Historical
    unreferenced objects are counted, never deleted or treated as corruption.
    """
    observed: dict[str, int] = {}
    for obj in mirror.list_objects("sha256"):
        if _KEY.fullmatch(obj.key) is None:
            continue
        if obj.key in observed or type(obj.size_bytes) is not int or obj.size_bytes < 0:
            raise RawDataError("Invalid or duplicate mirror listing metadata.")
        observed[obj.key] = obj.size_bytes

    pins = {item.pin.key: item.pin for item in inventory.files}
    status: dict[str, str] = {}
    for key, pin in sorted(pins.items()):
        if key not in observed:
            status[key] = "missing"
        elif observed[key] != pin.size_bytes:
            status[key] = "size_mismatch"
        elif verify_bytes:
            status[key] = _verify_object(mirror, pin)
        else:
            status[key] = "size_matched"

    grouped: dict[str, list[InventoryFile]] = {}
    for item in inventory.files:
        grouped.setdefault(item.dataset_id, []).append(item)
    datasets: list[dict[str, object]] = []
    for dataset, items in sorted(grouped.items()):
        counts = Counter(status[item.pin.key] for item in items)
        complete = all(status[item.pin.key] in _GOOD for item in items)
        datasets.append(
            {
                "dataset_id": dataset,
                "files": len(items),
                "bytes": sum(item.pin.size_bytes for item in items),
                "complete": complete,
                "all_bytes_verified": counts["verified"] == len(items),
                "status_counts": dict(sorted(counts.items())),
                "inputs": [
                    {
                        "path": item.path,
                        "sha256": item.pin.sha256,
                        "size_bytes": item.pin.size_bytes,
                        "status": status[item.pin.key],
                    }
                    for item in items
                ],
            }
        )
    complete = all(value in _GOOD for value in status.values())
    counts = Counter(status.values())
    return {
        "schema_version": 1,
        "registry_commit": inventory.commit,
        "expected_manifest_sha256": inventory.manifest_sha256,
        "expected_catalog_sha256": inventory.catalog_sha256,
        "verification_mode": "sha256" if verify_bytes else "listing_size",
        "complete": complete,
        "all_bytes_verified": counts["verified"] == len(pins),
        "dataset_count": len(datasets),
        "complete_dataset_count": sum(row["complete"] is True for row in datasets),
        "file_count": len(inventory.files),
        "unique_object_count": len(pins),
        "expected_unique_bytes": sum(pin.size_bytes for pin in pins.values()),
        "object_status_counts": dict(sorted(counts.items())),
        "unreferenced_mirror_objects": len(observed.keys() - pins.keys()),
        "objects": [
            {
                "key": key,
                "expected_bytes": pin.size_bytes,
                "listed_bytes": observed.get(key),
                "status": status[key],
            }
            for key, pin in sorted(pins.items())
        ],
        "datasets": datasets,
    }
