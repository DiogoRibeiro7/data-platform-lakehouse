"""Live archive and cache proof against a disposable S3-compatible service only.

The lab proves its v1 archive over S3 with its ONS fixture (``test_research_catalog_s3_live.py``,
against a local Garage). This test proves the same publication, replay without rewrites, loads and
offline cache with the generic fixture, for the v2 and the partitioned v3 archive. It runs only
with the opt-in ``DPL_LAKEHOUSE_S3_LIVE=1`` and an endpoint in ``DPL_LAKEHOUSE_S3_ENDPOINT``, for
example a disposable MinIO at ``http://127.0.0.1:9000``. The bucket (``DPL_LAKEHOUSE_S3_BUCKET``,
default ``example-bucket``) is created when it is missing, every object is written under a new key
prefix and deleted at the end, and the key pair defaults to MinIO's documented local defaults
(``DPL_LAKEHOUSE_S3_ACCESS_KEY_ID`` and ``DPL_LAKEHOUSE_S3_SECRET_ACCESS_KEY`` override it).
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from importlib import import_module
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from data_platform_connectors.object_storage.s3 import S3BlobStore
from test_generic_archive import _batch
from test_partitioned_archive import _stage

from data_platform_lakehouse.archive.catalogue import (
    DataCatalog,
    canonical,
    publish_catalogue,
    sha256,
)
from data_platform_lakehouse.archive.generic import from_generic
from data_platform_lakehouse.archive.partitioned import (
    PartitionCatalog,
    parse_partitioned,
    publish_partitioned,
)

LIVE = os.environ.get("DPL_LAKEHOUSE_S3_LIVE") == "1"
ENDPOINT = os.environ.get("DPL_LAKEHOUSE_S3_ENDPOINT", "")

pytestmark = pytest.mark.skipif(
    not (LIVE and ENDPOINT),
    reason="Requires a disposable S3-compatible service, DPL_LAKEHOUSE_S3_LIVE=1 and "
    "DPL_LAKEHOUSE_S3_ENDPOINT.",
)


@pytest.fixture
def s3() -> Iterator[tuple[Any, S3BlobStore]]:
    """A client and a store under a new key prefix, whose objects are deleted afterwards."""
    boto3 = import_module("boto3")
    bucket = os.environ.get("DPL_LAKEHOUSE_S3_BUCKET", "example-bucket")
    client = boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=os.environ.get("DPL_LAKEHOUSE_S3_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("DPL_LAKEHOUSE_S3_SECRET_ACCESS_KEY", "minioadmin"),
    )
    try:
        client.head_bucket(Bucket=bucket)
    except client.exceptions.ClientError:
        client.create_bucket(Bucket=bucket)
    prefix = f"lakehouse-live/{uuid.uuid4().hex}"
    try:
        yield client, S3BlobStore(client, bucket=bucket, key_prefix=prefix)
    finally:
        pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
        for page in pages:
            for item in page.get("Contents", []):
                client.delete_object(Bucket=bucket, Key=item["Key"])


def _selection(arguments: list[str]) -> dict[str, Any]:
    values = dict(zip(arguments[::2], arguments[1::2], strict=True))
    return {
        "root": Path(values["--work-root"]),
        "manifest_sha256": values["--curation-manifest-sha256"],
        "recipe": Path(values["--recipe"]),
        "inventory_manifest": Path(values["--inventory-manifest"]),
        "registry_catalog": Path(values["--registry-catalog"]),
        "registry_commit": values["--registry-commit"],
    }


def test_generic_archive_replay_and_offline_cache_over_real_s3(
    tmp_path: Path, s3: tuple[Any, S3BlobStore]
) -> None:
    pytest.importorskip("duckdb")
    client, store = s3
    manifest, candidates = from_generic(**_selection(_batch(tmp_path)))
    first = publish_catalogue(store, manifest, candidates)
    assert first["files_published"] == 1 and first["catalogue_published"] is True
    with patch.object(client, "put_object", side_effect=AssertionError("archive rewrite")):
        replay = publish_catalogue(store, manifest, candidates)
    assert replay["files_reused"] == 1 and replay["catalogue_published"] is False
    catalog = DataCatalog(tmp_path / "cache", store=store)
    (entry,) = catalog.search("example.observations")
    resolved = catalog.load(entry.pin())
    assert sha256(resolved.path.read_bytes()) == entry.parquet_sha256
    with patch.object(client, "get_object", side_effect=AssertionError("unexpected GET")):
        assert catalog.load(entry.pin()).path == resolved.path
        assert DataCatalog(catalog.cache_root).load(entry.pin()).path == resolved.path


def test_partitioned_archive_selective_reads_over_real_s3(
    tmp_path: Path, s3: tuple[Any, S3BlobStore]
) -> None:
    pytest.importorskip("duckdb")
    client, store = s3
    manifest, paths = _stage(tmp_path / "stage", _batch(tmp_path))
    raw = canonical(manifest)
    (entry,) = parse_partitioned(raw, sha256(raw))
    first = publish_partitioned(store, manifest, paths)
    assert first["shards_published"] == 2 and first["catalogue_published"] is True
    with patch.object(client, "put_object", side_effect=AssertionError("archive rewrite")):
        replay = publish_partitioned(store, manifest, paths)
    assert replay["shards_reused"] == 2 and replay["catalogue_published"] is False
    pin = ("example.observations", sha256(raw), entry.partition_set_sha256)
    selection = PartitionCatalog(tmp_path / "cache", store=store).load(*pin, values=(2021,))
    assert selection["selected_values"] == [2021] and selection["selected_rows"] == 1
    with patch.object(client, "get_object", side_effect=AssertionError("unexpected GET")):
        assert PartitionCatalog(tmp_path / "cache").load(*pin, values=(2021,)) == selection
