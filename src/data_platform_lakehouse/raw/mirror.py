"""Resolve immutable registry mirror objects without contacting source providers."""

from __future__ import annotations

import hashlib
import re
import tempfile
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Protocol

_CHUNK = 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")


class RawDataError(ValueError):
    """The selected raw object is missing, invalid or corrupt."""


class RawMirror(Protocol):
    """Read-only subset of the existing S3 adapter."""

    def open_reader(self, key: str) -> AbstractContextManager[tuple[int, BinaryIO]]: ...


@dataclass(frozen=True, slots=True)
class RawPin:
    """Trusted registry file identity; no arbitrary URLs or storage keys."""

    sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        if not isinstance(self.sha256, str) or _SHA256.fullmatch(self.sha256) is None:
            raise RawDataError("Expected a lowercase SHA-256 digest.")
        if type(self.size_bytes) is not int or self.size_bytes < 0:
            raise RawDataError("Expected a nonnegative integer file size.")

    @property
    def key(self) -> str:
        """Match the canonical registry's content-addressed R2 mirror."""
        return f"sha256/{self.sha256}"


@dataclass(frozen=True, slots=True)
class ResolvedRaw:
    """Verified local object and the transport used to obtain it."""

    pin: RawPin
    path: Path
    transport: str

    def describe(self) -> dict[str, object]:
        """Return machine-readable resolution evidence."""
        return {
            "sha256": self.pin.sha256,
            "size_bytes": self.pin.size_bytes,
            "mirror_key": self.pin.key,
            "path": str(self.path),
            "transport": self.transport,
        }


def verify_raw_stream(
    stream: BinaryIO, pin: RawPin, write: Callable[[bytes], int] | None = None
) -> None:
    """Verify exact length and SHA-256 while optionally copying bounded chunks."""
    digest = hashlib.sha256()
    remaining = pin.size_bytes
    while remaining:
        chunk = stream.read(min(_CHUNK, remaining))
        if not chunk or len(chunk) > remaining:
            raise RawDataError("Raw object length does not match the trusted pin.")
        digest.update(chunk)
        if write is not None and write(chunk) != len(chunk):
            raise RawDataError("Incomplete write while staging a raw object.")
        remaining -= len(chunk)
    if stream.read(1) or digest.hexdigest() != pin.sha256:
        raise RawDataError("Raw object length or SHA-256 does not match the trusted pin.")


class RawResolver:
    """Cache-first read-only resolver; the remote factory is called only on a miss.

    The cache directory must be private and trusted by the operator. Existing
    corrupt entries fail closed and are never silently replaced.
    """

    def __init__(
        self,
        cache_root: Path,
        *,
        mirror_factory: Callable[[], RawMirror] | None = None,
    ) -> None:
        self.cache_root = cache_root.expanduser().resolve()
        self._mirror_factory = mirror_factory

    def _verify_cached(self, path: Path, pin: RawPin) -> None:
        if path.is_symlink() or not path.is_file():
            raise RawDataError("Invalid cached raw object.")
        with path.open("rb") as stream:
            verify_raw_stream(stream, pin)

    def resolve(self, pin: RawPin) -> ResolvedRaw:
        """Resolve a trusted pin locally or from exactly one selected mirror.

        A temporary file is linked into place only after complete verification.
        Concurrent readers never observe a partially downloaded cache entry.
        """
        target = self.cache_root / pin.key
        if not target.resolve().is_relative_to(self.cache_root):
            raise RawDataError("Cache path escapes its root.")
        if target.exists() or target.is_symlink():
            self._verify_cached(target, pin)
            return ResolvedRaw(pin, target, "cache")
        if self._mirror_factory is None:
            raise RawDataError("Raw object is not in the offline cache.")
        mirror = self._mirror_factory()
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as output:
                temporary = Path(output.name)
                with mirror.open_reader(pin.key) as (length, stream):
                    if length != pin.size_bytes:
                        raise RawDataError("Mirror length does not match the trusted pin.")
                    verify_raw_stream(stream, pin, output.write)
            try:
                # A hard link publishes atomically without overwriting another writer.
                assert temporary is not None
                target.hardlink_to(temporary)
            except FileExistsError:
                self._verify_cached(target, pin)
            return ResolvedRaw(pin, target, "r2")
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
