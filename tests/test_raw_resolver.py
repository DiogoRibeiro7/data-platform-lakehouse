"""Offline contract tests for the cache-first registry mirror resolver."""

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

from data_platform_lakehouse.raw.cli import main
from data_platform_lakehouse.raw.mirror import RawDataError, RawPin, RawResolver, verify_raw_stream


class Mirror:
    """Read-only fake implementing the registry's exact object-key convention."""

    def __init__(self, payload: bytes, *, length: int | None = None) -> None:
        self.payload = payload
        self.length = len(payload) if length is None else length
        self.keys: list[str] = []

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        self.keys.append(key)
        with io.BytesIO(self.payload) as stream:
            yield self.length, stream


def pin_for(payload: bytes) -> RawPin:
    return RawPin(hashlib.sha256(payload).hexdigest(), len(payload))


@pytest.mark.parametrize("payload", [b"", b"registry data", b"x" * (2**20 + 1)])
def test_resolve_and_reuse(tmp_path: Path, payload: bytes) -> None:
    pin = pin_for(payload)
    mirror = Mirror(payload)
    resolver = RawResolver(tmp_path, mirror_factory=lambda: mirror)
    resolved = resolver.resolve(pin)
    assert resolved.path.read_bytes() == payload
    assert resolved.transport == "r2"
    assert mirror.keys == [pin.key]
    assert resolver.resolve(pin).transport == "cache"
    assert mirror.keys == [pin.key]
    assert RawResolver(tmp_path).resolve(pin).path == resolved.path


def test_cache_hit_never_constructs_mirror(tmp_path: Path) -> None:
    pin = pin_for(b"data")
    target = tmp_path / pin.key
    target.parent.mkdir()
    target.write_bytes(b"data")

    def unexpected() -> Mirror:
        pytest.fail("A cache hit must not construct the mirror.")

    assert RawResolver(tmp_path, mirror_factory=unexpected).resolve(pin).path == target


@pytest.mark.parametrize(
    ("payload", "length"),
    [(b"bad!", 4), (b"da", 4), (b"data!", 4), (b"data", 5)],
)
def test_invalid_remote_never_publishes(tmp_path: Path, payload: bytes, length: int) -> None:
    pin = pin_for(b"data")
    mirror = Mirror(payload, length=length)
    with pytest.raises(RawDataError):
        RawResolver(tmp_path, mirror_factory=lambda: mirror).resolve(pin)
    assert not (tmp_path / pin.key).exists()
    assert list((tmp_path / "sha256").iterdir()) == []


def test_corrupt_cache_fails_without_fallback(tmp_path: Path) -> None:
    pin = pin_for(b"data")
    target = tmp_path / pin.key
    target.parent.mkdir()
    target.write_bytes(b"bad!")
    mirror = Mirror(b"data")
    with pytest.raises(RawDataError):
        RawResolver(tmp_path, mirror_factory=lambda: mirror).resolve(pin)
    assert mirror.keys == []
    assert target.read_bytes() == b"bad!"


def test_offline_miss(tmp_path: Path) -> None:
    with pytest.raises(RawDataError, match="offline cache"):
        RawResolver(tmp_path).resolve(pin_for(b"missing"))
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("digest", ["../escape", "A" * 64, "a" * 63])
def test_bad_pin(digest: str) -> None:
    with pytest.raises(RawDataError):
        RawPin(digest, 4)


def test_negative_size() -> None:
    with pytest.raises(RawDataError):
        RawPin("a" * 64, -1)


def test_missing_remote(tmp_path: Path) -> None:
    class MissingMirror:
        @contextmanager
        def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
            if key:
                raise FileNotFoundError("missing")
            yield 0, io.BytesIO()

    pin = pin_for(b"data")
    with pytest.raises(FileNotFoundError):
        RawResolver(tmp_path, mirror_factory=MissingMirror).resolve(pin)
    assert not (tmp_path / pin.key).exists()
    assert not list((tmp_path / "sha256").iterdir())


def test_cli_cache_hit_without_credentials(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    pin = pin_for(b"data")
    RawResolver(tmp_path, mirror_factory=lambda: Mirror(b"data")).resolve(pin)
    with patch("data_platform_lakehouse.raw.cli.S3BlobStore.from_boto3") as constructor:
        main(
            [
                "--sha256",
                pin.sha256,
                "--size-bytes",
                str(pin.size_bytes),
                "--cache-root",
                str(tmp_path),
                "--backend",
                "r2",
            ],
            environ={},
        )
        constructor.assert_not_called()
    assert json.loads(capsys.readouterr().out)["transport"] == "cache"


def test_verify_raw_stream_rejects_short_write() -> None:
    payload = b"data"
    with io.BytesIO(payload) as stream, pytest.raises(RawDataError, match="Incomplete write"):
        verify_raw_stream(stream, pin_for(payload), lambda chunk: len(chunk) - 1)
