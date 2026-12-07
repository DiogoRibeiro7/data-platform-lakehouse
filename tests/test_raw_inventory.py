"""Test independent inventory coverage, integrity and read-only reconciliation."""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO
from unittest.mock import patch

import pytest
from data_platform_core.storage.store import StoredObject

from data_platform_lakehouse.raw.inventory import read_inventory, reconcile
from data_platform_lakehouse.raw.inventory_cli import main
from data_platform_lakehouse.raw.mirror import RawDataError

_COMMIT = "a" * 40


def _entry(dataset: str, name: str, payload: bytes) -> dict[str, object]:
    digest = hashlib.sha256(payload).hexdigest()
    return {
        "dataset_id": dataset,
        "path": f"datasets/{dataset}/raw/{name}",
        "sha256": digest,
        "bytes": len(payload),
        "key": f"sha256/{digest}",
    }


def _write(path: Path, value: object) -> Path:
    path.write_text(json.dumps(value), encoding="utf-8")
    return path


def _manifest(entries: list[dict[str, object]]) -> dict[str, object]:
    return {
        "commit": _COMMIT,
        "key_format": "sha256/<sha256 of the file bytes>",
        "files": entries,
    }


def _catalog(*datasets: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "datasets": [{"id": name, "path": f"datasets/{name}"} for name in datasets],
    }


class Mirror:
    """Read-only fake that records listing and GET requests."""

    def __init__(self, objects: dict[str, bytes], *, listed: dict[str, int] | None = None) -> None:
        self.objects = objects
        self.listed = {key: len(value) for key, value in objects.items()}
        if listed is not None:
            self.listed = listed
        self.reads: list[str] = []

    def list_objects(self, prefix: str = "") -> list[StoredObject]:
        return [
            StoredObject(key, size) for key, size in self.listed.items() if key.startswith(prefix)
        ]

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        self.reads.append(key)
        if key not in self.objects:
            raise FileNotFoundError(key)
        payload = self.objects[key]
        with io.BytesIO(payload) as stream:
            yield len(payload), stream


def test_reconcile_deduplicates_and_distinguishes_verification(tmp_path: Path) -> None:
    payload = b"data"
    a = _entry("first", "a.csv", payload)
    b = _entry("second", "b.csv", payload)
    manifest = _write(tmp_path / "manifest.json", _manifest([a, b]))
    catalog = _write(tmp_path / "catalog.json", _catalog("first", "second"))
    inventory = read_inventory(manifest, catalog, expected_commit=_COMMIT)
    key = str(a["key"])
    mirror = Mirror({key: payload, "sha256/" + "f" * 64: b"old"})
    report = reconcile(inventory, mirror)
    assert report["complete"] is True
    assert report["all_bytes_verified"] is False
    assert report["object_status_counts"] == {"size_matched": 1}
    assert report["file_count"] == 2
    assert report["unique_object_count"] == 1
    assert report["expected_unique_bytes"] == 4
    assert report["unreferenced_mirror_objects"] == 1
    assert mirror.reads == []
    report = reconcile(inventory, mirror, verify_bytes=True)
    assert report["all_bytes_verified"] is True
    assert report["complete_dataset_count"] == 2
    assert report["object_status_counts"] == {"verified": 1}
    assert mirror.reads == [key]


def test_reconcile_reports_missing_wrong_size_and_bad_bytes(tmp_path: Path) -> None:
    entries = [
        _entry("first", "missing", b"missing"),
        _entry("first", "wrong-size", b"size"),
        _entry("second", "corrupt", b"good"),
        _entry("second", "valid", b"ok"),
    ]
    manifest = _write(tmp_path / "manifest.json", _manifest(entries))
    catalog = _write(tmp_path / "catalog.json", _catalog("first", "second"))
    inventory = read_inventory(manifest, catalog, expected_commit=_COMMIT)
    mirror = Mirror(
        {
            str(entries[1]["key"]): b"x",
            str(entries[2]["key"]): b"evil",
            str(entries[3]["key"]): b"ok",
        }
    )
    report = reconcile(inventory, mirror, verify_bytes=True)
    assert report["complete"] is False
    assert report["complete_dataset_count"] == 0
    assert report["object_status_counts"] == {
        "missing": 1,
        "size_mismatch": 1,
        "checksum_mismatch": 1,
        "verified": 1,
    }
    assert set(mirror.reads) == {str(entries[2]["key"]), str(entries[3]["key"])}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("key", "sha256/" + "f" * 64),
        ("bytes", True),
        ("bytes", -1),
        ("path", "datasets/first/raw/../escape"),
        ("dataset_id", "other"),
    ],
)
def test_invalid_expected_file(tmp_path: Path, field: str, value: object) -> None:
    entry = _entry("first", "file", b"data")
    entry[field] = value
    manifest = _write(tmp_path / "manifest.json", _manifest([entry]))
    catalog = _write(tmp_path / "catalog.json", _catalog("first"))
    with pytest.raises(RawDataError):
        read_inventory(manifest, catalog, expected_commit=_COMMIT)


def test_wrong_commit_and_incomplete_catalog(tmp_path: Path) -> None:
    manifest = _write(tmp_path / "manifest.json", _manifest([_entry("first", "file", b"x")]))
    catalog = _write(tmp_path / "catalog.json", _catalog("first", "second"))
    with pytest.raises(RawDataError, match="commit"):
        read_inventory(manifest, catalog, expected_commit="b" * 40)
    with pytest.raises(RawDataError, match="cover"):
        read_inventory(manifest, catalog, expected_commit=_COMMIT)


def test_duplicate_path_rejected(tmp_path: Path) -> None:
    entry = _entry("first", "file", b"x")
    manifest = _write(tmp_path / "manifest.json", _manifest([entry, entry]))
    catalog = _write(tmp_path / "catalog.json", _catalog("first"))
    with pytest.raises(RawDataError, match="duplicate"):
        read_inventory(manifest, catalog, expected_commit=_COMMIT)


def test_object_disappearing_after_listing_is_missing(tmp_path: Path) -> None:
    entry = _entry("first", "file", b"x")
    manifest = _write(tmp_path / "manifest.json", _manifest([entry]))
    catalog = _write(tmp_path / "catalog.json", _catalog("first"))
    inventory = read_inventory(manifest, catalog, expected_commit=_COMMIT)
    report = reconcile(inventory, Mirror({}, listed={str(entry["key"]): 1}), verify_bytes=True)
    assert report["object_status_counts"] == {"missing": 1}
    assert report["complete"] is False


def test_cli_emits_report_on_incomplete_inventory(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    entry = _entry("first", "file", b"x")
    manifest = _write(tmp_path / "manifest.json", _manifest([entry]))
    catalog = _write(tmp_path / "catalog.json", _catalog("first"))
    with (
        patch(
            "data_platform_lakehouse.raw.inventory_cli.open_registry_mirror",
            return_value=Mirror({}),
        ),
        pytest.raises(SystemExit) as exc,
    ):
        main(
            [
                "--manifest",
                str(manifest),
                "--catalog",
                str(catalog),
                "--commit",
                _COMMIT,
            ],
            environ={},
        )
    assert exc.value.code == 2
    assert json.loads(capsys.readouterr().out)["object_status_counts"] == {"missing": 1}
