"""Byte-equality of the raw mirror (Bronze) with data-platform-lab.

The content-addressed object keys (``sha256/<digest>``), the layout of the verified raw cache
and its temporary files, the transports a resolution reports (``cache`` and ``r2``), the
resolution evidence, how a stream is read and verified, the inventory's validation and every
error message, the reconciliation report (its keys, their order and its values), and the
raw-data and raw-inventory commands' output, exit codes and sanitised messages must not change
when the lab starts importing these modules from here: existing caches, audit reports and their
consumers depend on them. Every expected value below was computed by running the scenario code
in this file against the lab's own modules at ``SOURCE_COMMIT`` (a ``git archive`` export of
``python/src``, with DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and
frozen here. All inputs are neutral examples, and no settings file is read.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import tempfile
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from functools import cache, partial
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

import pytest

from data_platform_lakehouse.raw import cli as raw_cli
from data_platform_lakehouse.raw import extensions as raw_extensions
from data_platform_lakehouse.raw import inventory as raw_inventory
from data_platform_lakehouse.raw import inventory_cli as raw_inventory_cli
from data_platform_lakehouse.raw import mirror as raw_mirror

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Scenario code. It was run against the lab's research/raw.py, research/raw_extensions.py,
# research/raw_cli.py, research/inventory.py and research/inventory_cli.py at SOURCE_COMMIT to
# compute FROZEN, and the tests below run it, unchanged, against this package's modules. The
# mirror is a recording stand-in for the S3 adapter, the adapter's constructor is replaced by a
# recorder, and each case gets its own empty temporary cache. Every command gets an explicit
# environment, so no settings file is read. Local paths are shown relative to the cache
# (<cache>), temporary file names by their pattern (tmp<random>).

COMMIT = "0123456789abcdef" * 2 + "01234567"
"""A registry commit: 40 lowercase hexadecimal digits."""
ACCOUNT = "0123456789abcdef" * 2
"""Shaped like a Cloudflare account ID, as the settings require; not one."""
ENDPOINT = f"https://{ACCOUNT}.r2.cloudflarestorage.com"
OTHER_ENDPOINT = f"https://{'fedcba9876543210' * 2}.eu.r2.cloudflarestorage.com"
MIRROR_KEY, MIRROR_SECRET = "a" * 32, "b" * 64
"""Shaped like an R2 S3 key pair, as the settings require; not credentials."""
MIRROR_CREDENTIALS = {
    "DPL_MIRROR_ACCESS_KEY_ID": MIRROR_KEY,
    "DPL_MIRROR_SECRET_ACCESS_KEY": MIRROR_SECRET,
}
MIRROR_SETTINGS = {
    "DPL_MIRROR_BUCKET": "example-mirror",
    "DPL_MIRROR_ENDPOINT": ENDPOINT,
    **MIRROR_CREDENTIALS,
}
COMMAND_ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0"}
"""argparse wraps its usage to the terminal's width, and Python 3.14 colours it on terminals."""
PAYLOADS = {
    "a": b"registry data\n",
    "b": b"date,value\n2026-01-01,1\n",
    "c": b"x" * (2**20 + 3),
    "d": b"",
    "e": b"second object\n",
    "f": b"third object\n",
    "g": b"fourth object\n",
    "h": b"fifth object\n",
}
_TEMPORARY = re.compile(r"tmp[a-z0-9_]{8}")


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _key(name: str) -> str:
    return f"sha256/{_sha(PAYLOADS[name])}"


def _raised(error: BaseException) -> str:
    return f"raised {type(error).__name__}: {error}"


def _outcome(function: Callable[[], Any]) -> Any:
    """What ``function`` returned, or what it raised."""
    try:
        return function()
    except Exception as error:
        return _raised(error)


@contextmanager
def _swapped(owner: Any, name: str, value: Any) -> Iterator[None]:
    """Replace an attribute of a module or class, restoring the original object afterwards."""
    saved = vars(owner)[name]
    setattr(owner, name, value)
    try:
        yield
    finally:
        setattr(owner, name, saved)


@contextmanager
def _environment(values: Mapping[str, str]) -> Iterator[None]:
    saved = {name: os.environ.get(name) for name in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@contextmanager
def _directory() -> Iterator[Path]:
    with tempfile.TemporaryDirectory() as name:
        yield Path(name).resolve()


def _listing(root: Path) -> list[str]:
    """Every file and directory below ``root``, relative, directories with a trailing slash."""
    entries = []
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        entries.append(relative + "/" if path.is_dir() else relative)
    return entries


def _shown(text: str, root: Path) -> str:
    """``text`` with ``root`` and the paths below it shown as ``<cache>/...``."""
    for name in sorted(PAYLOADS):
        target = root / _key(name)
        label = f"<cache>/{_key(name)}"
        text = text.replace(json.dumps(str(target))[1:-1], label).replace(str(target), label)
    return text.replace(json.dumps(str(root))[1:-1], "<cache>").replace(str(root), "<cache>")


def _evidence(resolved: Any, root: Path) -> dict[str, Any]:
    described = resolved.describe()
    described["path"] = _shown(described["path"], root)
    return {"type": type(resolved).__name__, "describe": described}


class _Stream:
    """A stream that records each read; ``extra`` bytes come with every read."""

    def __init__(self, log: list[str], payload: bytes, *, extra: int = 0) -> None:
        self.log = log
        self.payload = payload
        self.offset = 0
        self.extra = extra

    def read(self, size: int = -1) -> bytes:
        self.log.append(f"read({size})")
        end = len(self.payload) if size < 0 else self.offset + size + self.extra
        chunk = self.payload[self.offset : end]
        self.offset += len(chunk)
        return chunk


class _Mirror:
    """A read-only stand-in for the S3 adapter that records every request.

    ``objects`` holds the bytes a GET returns, ``listed`` the listing (by default the objects
    with their sizes), ``lengths`` a length to announce instead of the true one, ``failures``
    an error to raise on a GET, ``during_read`` runs while a GET is open, and
    ``listing_error`` is raised by the listing.
    """

    def __init__(
        self,
        log: list[str],
        objects: Mapping[str, bytes],
        *,
        stored: Any = None,
        listed: list[tuple[str, Any]] | None = None,
        lengths: Mapping[str, int] | None = None,
        failures: Mapping[str, BaseException] | None = None,
        during_read: Callable[[str], None] | None = None,
        listing_error: Exception | None = None,
    ) -> None:
        self.log = log
        self.objects = dict(objects)
        self.stored = stored
        self.listed = [(key, len(value)) for key, value in objects.items()]
        if listed is not None:
            self.listed = listed
        self.lengths = dict(lengths or {})
        self.failures = dict(failures or {})
        self.during_read = during_read
        self.listing_error = listing_error

    def list_objects(self, prefix: str = "") -> list[Any]:
        self.log.append(f"list_objects({prefix!r})")
        if self.listing_error is not None:
            raise self.listing_error
        return [self.stored(key, size) for key, size in self.listed if key.startswith(prefix)]

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        self.log.append(f"open_reader({key!r})")
        if key in self.failures:
            raise self.failures[key]
        if key not in self.objects:
            raise FileNotFoundError(key)
        payload = self.objects[key]
        if self.during_read is not None:
            self.during_read(key)
        with io.BytesIO(payload) as stream:
            yield self.lengths.get(key, len(payload)), stream


class _Constructor:
    """Stands in for ``S3BlobStore.from_boto3``: records its arguments, returns a mirror."""

    def __init__(self, log: list[str], mirror: Any = None, error: Exception | None = None) -> None:
        self.log = log
        self.mirror = mirror
        self.error = error

    def __call__(self, **arguments: Any) -> Any:
        self.log.append(f"S3BlobStore.from_boto3({json.dumps(arguments)})")
        if self.error is not None:
            raise self.error
        return self.mirror


def _command(
    main: Callable[..., None], argv: list[str], environ: Mapping[str, str], root: Path
) -> dict[str, Any]:
    """Run a command's ``main``: its exit status, standard output and standard error."""
    stdout, stderr = io.StringIO(), io.StringIO()
    status: Any = None
    with _environment(COMMAND_ENVIRONMENT), redirect_stdout(stdout), redirect_stderr(stderr):
        try:
            main(argv, environ=environ)
        except SystemExit as stop:
            status = stop.code
        except Exception as error:
            status = _raised(error)
    return {
        "exit": status,
        "stdout": _shown(stdout.getvalue(), root),
        "stderr": _shown(stderr.getvalue(), root),
    }


# The raw mirror: pins, their object keys and the resolution evidence.


def _pin_key(mirror: Any, digest: Any, size: Any) -> str:
    return str(mirror.RawPin(digest, size).key)


def pins(mirror: Any) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    for name in ("a", "c", "d"):
        payload = PAYLOADS[name]
        pin = mirror.RawPin(_sha(payload), len(payload))
        cases[f"pin of {len(payload)} bytes"] = [pin.key, repr(pin)]
    invalid: dict[str, tuple[Any, Any]] = {
        "relative path": ("../escape", 4),
        "uppercase digest": ("A" * 64, 4),
        "short digest": ("a" * 63, 4),
        "long digest": ("a" * 65, 4),
        "non-hexadecimal digest": ("g" * 64, 4),
        "digest and newline": ("a" * 64 + "\n", 4),
        "bytes digest": (b"a" * 64, 4),
        "no digest": (None, 4),
        "negative size": ("a" * 64, -1),
        "boolean size": ("a" * 64, True),
        "float size": ("a" * 64, 4.0),
        "string size": ("a" * 64, "4"),
        "no size": ("a" * 64, None),
        "zero size": ("a" * 64, 0),
        "large size": ("a" * 64, 2**63),
    }
    for name, (digest, size) in invalid.items():
        cases[name] = _outcome(partial(_pin_key, mirror, digest, size))
    pin = mirror.RawPin(_sha(PAYLOADS["a"]), len(PAYLOADS["a"]))
    for transport in ("cache", "r2"):
        resolved = mirror.ResolvedRaw(pin, PurePosixPath("/cache") / pin.key, transport)
        cases[f"describe {transport}"] = resolved.describe()
    return cases


def _verify(mirror: Any, payload: bytes, expected: bytes, **options: Any) -> list[Any]:
    log: list[str] = []
    pin = mirror.RawPin(_sha(expected), len(expected))
    stream = _Stream(log, payload, extra=options.pop("extra", 0))
    writer = options.pop("writer", None)
    if writer == "recording":

        def writer(chunk: bytes) -> int:
            log.append(f"write({len(chunk)})")
            return len(chunk)

    elif writer == "short":

        def writer(chunk: bytes) -> int:
            log.append(f"write({len(chunk)})")
            return len(chunk) - 1

    elif writer == "silent":

        def writer(chunk: bytes) -> Any:
            log.append(f"write({len(chunk)})")
            return None

    outcome = _outcome(partial(mirror.verify_raw_stream, stream, pin, writer))
    return [*log, outcome]


def verification(mirror: Any) -> dict[str, Any]:
    a, c, d = PAYLOADS["a"], PAYLOADS["c"], PAYLOADS["d"]
    return {
        "exact": _verify(mirror, a, a),
        "exact, copied": _verify(mirror, a, a, writer="recording"),
        "empty": _verify(mirror, d, d, writer="recording"),
        "two chunks, copied": _verify(mirror, c, c, writer="recording"),
        "short": _verify(mirror, a[:-1], a, writer="recording"),
        "long": _verify(mirror, a + b"!", a, writer="recording"),
        "other bytes": _verify(mirror, a.upper(), a, writer="recording"),
        "empty expected, one byte": _verify(mirror, b"!", d),
        "a read longer than asked": _verify(mirror, a + b"!", a, extra=1),
        "short write": _verify(mirror, a, a, writer="short"),
        "write returns nothing": _verify(mirror, a, a, writer="silent"),
    }


def _resolve_case(
    mirror: Any,
    *,
    name: str = "a",
    objects: Mapping[str, bytes] | None = None,
    cached: bytes | str | None = None,
    factory: str = "mirror",
    **options: Any,
) -> list[Any]:
    """Resolve the pin of ``PAYLOADS[name]`` in an empty cache, logging every step."""
    log: list[Any] = []
    payload = PAYLOADS[name]
    pin = mirror.RawPin(_sha(payload), len(payload))
    with _directory() as root:
        target = root / pin.key
        if cached == "directory":
            target.mkdir(parents=True)
        elif isinstance(cached, bytes):
            target.parent.mkdir(parents=True)
            target.write_bytes(cached)
        writer = options.pop("writer", None)

        def during_read(key: str) -> None:
            names = sorted(path.name for path in target.parent.iterdir())
            log.append(f"while reading: {[_TEMPORARY.sub('tmp<random>', item) for item in names]}")
            if writer is not None:
                target.write_bytes(writer)

        stand_in = _Mirror(
            log, {pin.key: payload} if objects is None else objects, during_read=during_read
        )
        stand_in.lengths = dict(options.pop("lengths", {}))
        stand_in.failures = dict(options.pop("failures", {}))

        def open_mirror() -> Any:
            log.append("mirror_factory()")
            if factory == "failing":
                raise RuntimeError("The mirror is not configured.")
            return stand_in

        resolver = mirror.RawResolver(
            root, mirror_factory=None if factory == "none" else open_mirror
        )
        log.append(f"cache_root is the cache: {resolver.cache_root == root}")
        try:
            resolved = resolver.resolve(pin)
        except Exception as error:
            log.append(_raised(error))
        else:
            log.append(_evidence(resolved, root))
            log.append(f"cached bytes match: {target.read_bytes() == payload}")
        log.append(f"listing: {_listing(root)}")
        if isinstance(cached, bytes):
            log.append(f"cached entry unchanged: {target.read_bytes() == cached}")
    return log


def resolution(mirror: Any) -> dict[str, Any]:
    a = PAYLOADS["a"]
    corrupt = a.upper()
    cases: dict[str, Any] = {
        "miss": _resolve_case(mirror),
        "miss, two chunks": _resolve_case(mirror, name="c"),
        "miss, empty object": _resolve_case(mirror, name="d"),
        "offline miss": _resolve_case(mirror, factory="none"),
        "hit": _resolve_case(mirror, cached=a),
        "hit, offline": _resolve_case(mirror, cached=a, factory="none"),
        "corrupt cache entry": _resolve_case(mirror, cached=corrupt),
        "short cache entry": _resolve_case(mirror, cached=a[:-1]),
        "cache entry is a directory": _resolve_case(mirror, cached="directory"),
        "announced length differs": _resolve_case(mirror, lengths={_key("a"): len(a) + 1}),
        "short object": _resolve_case(
            mirror, objects={_key("a"): a[:-1]}, lengths={_key("a"): len(a)}
        ),
        "long object": _resolve_case(
            mirror, objects={_key("a"): a + b"!"}, lengths={_key("a"): len(a)}
        ),
        "corrupt object": _resolve_case(mirror, objects={_key("a"): corrupt}),
        "missing object": _resolve_case(mirror, objects={}),
        "read failure": _resolve_case(
            mirror, failures={_key("a"): OSError("The connection was reset.")}
        ),
        "mirror factory failure": _resolve_case(mirror, factory="failing"),
        "another writer, same bytes": _resolve_case(mirror, writer=a),
        "another writer, corrupt bytes": _resolve_case(mirror, writer=corrupt),
    }
    log: list[str] = []
    with _directory() as root:
        resolver = mirror.RawResolver(root, mirror_factory=lambda: _Mirror(log, {_key("a"): a}))
        pin = mirror.RawPin(_sha(a), len(a))
        first = resolver.resolve(pin)
        again = resolver.resolve(pin)
        offline = mirror.RawResolver(root).resolve(pin)
        cases["miss, then hits"] = [
            *log,
            *(_evidence(item, root) for item in (first, again, offline)),
            f"listing: {_listing(root)}",
        ]
    return cases


# The extension point for contract resolvers.


@contextmanager
def _empty_registry(extensions: Any) -> Iterator[Any]:
    """An empty contract-resolver registry with no loaders, as a stand-alone package has."""
    point = type(extensions.CONTRACT_RESOLVERS)("scenario raw contract resolvers")
    with _swapped(extensions, "CONTRACT_RESOLVERS", point), _swapped(extensions, "_resolvers", []):
        yield point


def _scenario_resolver(
    resolver: Any, contracts: tuple[Path, ...], workspace: Path
) -> dict[str, object]:
    return {"contracts": len(contracts)}


def extension_point(extensions: Any) -> dict[str, Any]:
    cases: dict[str, Any] = {"extension point": repr(extensions.CONTRACT_RESOLVERS)}
    log: list[str] = []
    with _empty_registry(extensions) as point:
        cases["empty"] = _outcome(extensions.contract_resolver)

        def loader() -> None:
            log.append("loader()")
            extensions.register_contract_resolver(_scenario_resolver)

        point.add_loader(loader)
        cases["loaded"] = [
            _outcome(lambda: extensions.contract_resolver() is _scenario_resolver),
            _outcome(lambda: extensions.contract_resolver() is _scenario_resolver),
            *log,
        ]
        cases["the same again"] = _outcome(
            partial(extensions.register_contract_resolver, _scenario_resolver)
        )
        cases["another"] = _outcome(
            partial(extensions.register_contract_resolver, lambda resolver, paths, workspace: {})
        )
        try:
            extensions.register_contract_resolver(dict)
        except Exception as error:
            cases["error classes"] = [item.__name__ for item in type(error).__mro__]
        cases["still the first"] = extensions.contract_resolver() is _scenario_resolver
    return cases


# The raw-data command and the registry mirror it opens.

LEGACY_SETTINGS = {
    "DPL_MIRROR_BUCKET": "example-mirror",
    "DPL_MIRROR_ENDPOINT": ENDPOINT,
    "AWS_ACCESS_KEY_ID": "c" * 32,
    "AWS_SECRET_ACCESS_KEY": "d" * 64,
}


def _resolving(
    mirror: Any, log: list[str], names: tuple[str, ...], error: Exception | None = None
) -> Callable[..., dict[str, object]]:
    """A contract resolver that logs its arguments, then resolves the pins of ``names``."""

    def resolve(resolver: Any, contracts: tuple[Path, ...], workspace: Path) -> dict[str, object]:
        log.append(
            f"resolve({type(resolver).__name__}, {[path.as_posix() for path in contracts]}, "
            f"{workspace.as_posix()!r})"
        )
        if error is not None:
            raise error
        transports = []
        for name in names:
            payload = PAYLOADS[name]
            resolved = resolver.resolve(mirror.RawPin(_sha(payload), len(payload)))
            transports.append(resolved.transport)
        return {"contracts": [path.as_posix() for path in contracts], "transports": transports}

    return resolve


class _Resolved:
    def describe(self) -> dict[str, object]:
        return {"resolved": "by the stand-in"}


def _recording_resolver(log: list[str]) -> type:
    """Stands in for ``RawResolver``: logs the cache root and whether a mirror can be opened."""

    class RecordingResolver:
        def __init__(self, cache_root: Path, *, mirror_factory: Any = None) -> None:
            below = cache_root.relative_to(Path.home()).as_posix()
            factory = "None" if mirror_factory is None else "a factory"
            log.append(f"RawResolver(<home>/{below}, mirror_factory={factory})")

        def resolve(self, pin: Any) -> _Resolved:
            log.append(f"resolve({pin.key})")
            return _Resolved()

    return RecordingResolver


def raw_data_command(mirror: Any, extensions: Any, cli: Any) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    log: list[str] = []
    stand_in = _Mirror(log, {_key(name): PAYLOADS[name] for name in "bcefgh"})
    constructor = _Constructor(log, stand_in)
    with _directory() as root:
        cached = root / _key("a")
        cached.parent.mkdir(parents=True)
        cached.write_bytes(PAYLOADS["a"])

        def run(
            *argv: str,
            environ: Mapping[str, str] = MIRROR_SETTINGS,
            resolver: Callable[..., dict[str, object]] | None = None,
        ) -> dict[str, Any]:
            log.clear()
            with _swapped(cli.S3BlobStore, "from_boto3", constructor), _empty_registry(extensions):
                if resolver is not None:
                    extensions.register_contract_resolver(resolver)
                result = _command(cli.main, list(argv), environ, root)
            return {"calls": list(log), **result}

        def pin(name: str) -> tuple[str, ...]:
            return ("--sha256", _sha(PAYLOADS[name]), "--size-bytes", str(len(PAYLOADS[name])))

        cache = ("--cache-root", str(root))
        r2 = ("--backend", "r2")
        other = ("--r2-bucket", "example-other", "--r2-endpoint", OTHER_ENDPOINT)
        cases["offline hit"] = run(*pin("a"), *cache, environ={})
        cases["offline miss"] = run(*pin("b"), *cache, environ={})
        cases["r2 hit without settings"] = run(*pin("a"), *cache, *r2, environ={})
        cases["r2 miss without settings"] = run(*pin("b"), *cache, *r2, environ={})
        cases["r2 miss"] = run(*pin("b"), *cache, *r2)
        cases["r2 hit after the miss"] = run(*pin("b"), *cache, *r2)
        cases["r2 miss, two chunks, explicit location"] = run(
            *pin("c"), *cache, *r2, *other, environ=MIRROR_CREDENTIALS
        )
        cases["r2 miss, legacy credentials"] = run(*pin("e"), *cache, *r2, environ=LEGACY_SETTINGS)
        constructor.error = RuntimeError(f"SignatureDoesNotMatch for {MIRROR_SECRET}")
        cases["r2 construction failure"] = run(*pin("f"), *cache, *r2)
        constructor.error = None
        stand_in.failures[_key("f")] = OSError(f"AccessDenied for {MIRROR_KEY}")
        cases["r2 read failure"] = run(*pin("f"), *cache, *r2)
        cases["invalid pin"] = run("--sha256", "../escape", "--size-bytes", "4", *cache, environ={})
        cases["negative size"] = run("--sha256", _sha(PAYLOADS["a"]), "--size-bytes", "-1", *cache)
        cases["wrong size, cached"] = run(
            "--sha256", _sha(PAYLOADS["a"]), "--size-bytes", "15", *cache, *r2
        )
        cases["location without r2"] = run(*pin("a"), *cache, "--r2-bucket", "example-other")
        cases["endpoint without r2"] = run(*pin("a"), *cache, "--r2-endpoint", OTHER_ENDPOINT)
        cases["sha256 without size"] = run("--sha256", _sha(PAYLOADS["a"]), *cache)
        cases["sha256 and workspace"] = run(*pin("a"), "--workspace", "workspace", *cache)
        cases["contract without workspace"] = run("--contract", "contracts/a.json", *cache)
        cases["contract and size"] = run(
            "--contract", "contracts/a.json", "--workspace", "workspace", "--size-bytes", "4"
        )
        cases["no selection"] = run(*cache)
        cases["both selections"] = run(*pin("a"), "--contract", "contracts/a.json", *cache)
        cases["invalid size"] = run("--sha256", _sha(PAYLOADS["a"]), "--size-bytes", "four")
        cases["unknown argument"] = run(*pin("a"), *cache, "--verbose")
        cases["help"] = run("--help")
        contracts = (
            "--contract",
            "contracts/b.json",
            "--contract",
            "contracts/a.json",
            "--workspace",
            "workspace",
        )
        cases["contracts without a resolver"] = run(*contracts, *cache, environ={})
        cases["contracts, offline"] = run(
            *contracts, *cache, environ={}, resolver=_resolving(mirror, log, ("a", "a", "b"))
        )
        cases["contracts, r2"] = run(
            *contracts, *cache, *r2, resolver=_resolving(mirror, log, ("a", "g", "h"))
        )
        cases["contracts, offline miss"] = run(
            *contracts, *cache, environ={}, resolver=_resolving(mirror, log, ("d",))
        )
        failure = ValueError(f"Invalid contract at /private/{MIRROR_SECRET}")
        cases["contracts, resolver failure"] = run(
            *contracts, *cache, environ={}, resolver=_resolving(mirror, log, (), failure)
        )
        with _swapped(cli, "RawResolver", _recording_resolver(log)):
            cases["default cache root"] = run(*pin("a"), environ={})
            cases["default cache root, r2"] = run(*pin("a"), *r2)
        cases["cache listing"] = _listing(root)
    return cases


def _open_mirror(cli: Any, bucket: Any, endpoint: Any, settings: Any, **options: Any) -> str:
    return f"returned {cli.open_registry_mirror(bucket, endpoint, settings, **options)!r}"


def registry_mirror(cli: Any) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    log: list[str] = []
    constructor = _Constructor(log, "the S3 adapter")
    variants: dict[str, tuple[Any, Any, Mapping[str, str], dict[str, Any]]] = {
        "settings": (None, None, MIRROR_SETTINGS, {}),
        "explicit location": ("example-other", OTHER_ENDPOINT, MIRROR_CREDENTIALS, {}),
        "explicit location over settings": (
            "example-other",
            OTHER_ENDPOINT,
            MIRROR_SETTINGS,
            {},
        ),
        "account endpoint": (
            None,
            None,
            {
                "DPL_MIRROR_BUCKET": "example-mirror",
                "R2_ACCOUNT_ID": ACCOUNT,
                **MIRROR_CREDENTIALS,
            },
            {},
        ),
        "legacy credentials": (None, None, LEGACY_SETTINGS, {}),
        "legacy credentials refused": (
            None,
            None,
            LEGACY_SETTINGS,
            {"allow_legacy_credentials": False},
        ),
        "curated settings only": (
            None,
            None,
            {
                "DPL_CURATED_BUCKET": "example-curated",
                "DPL_CURATED_ENDPOINT": ENDPOINT,
                "DPL_CURATED_READ_ACCESS_KEY_ID": "e" * 32,
                "DPL_CURATED_READ_SECRET_ACCESS_KEY": "f" * 64,
            },
            {},
        ),
        "nothing": (None, None, {}, {}),
        "half a key pair": (
            None,
            None,
            {
                "DPL_MIRROR_BUCKET": "example-mirror",
                "DPL_MIRROR_ENDPOINT": ENDPOINT,
                "DPL_MIRROR_ACCESS_KEY_ID": MIRROR_KEY,
            },
            {},
        ),
        "invalid endpoint": (None, None, {**MIRROR_SETTINGS, "DPL_MIRROR_ENDPOINT": "mirror"}, {}),
    }
    for name, (bucket, endpoint, settings, options) in variants.items():
        log.clear()
        with _swapped(cli.S3BlobStore, "from_boto3", constructor):
            try:
                outcome = [_open_mirror(cli, bucket, endpoint, settings, **options)]
            except Exception as error:
                outcome = [_raised(error)]
                summary = getattr(error, "summary", None)
                if summary is not None:
                    outcome.append(summary())
        cases[name] = [*log, *outcome]
    return cases


# The inventory and its reconciliation.

_ABSENT = object()


def _without_absent(value: dict[str, Any]) -> dict[str, Any]:
    return {key: item for key, item in value.items() if item is not _ABSENT}


def _file(dataset: str, name: str, payload: str, **changes: Any) -> dict[str, Any]:
    digest = _sha(PAYLOADS[payload])
    entry = {
        "dataset_id": dataset,
        "path": f"datasets/{dataset}/raw/{name}",
        "sha256": digest,
        "bytes": len(PAYLOADS[payload]),
        "key": f"sha256/{digest}",
    }
    return _without_absent({**entry, **changes})


def _manifest(files: Any, /, **changes: Any) -> dict[str, Any]:
    manifest = {"commit": COMMIT, "key_format": "sha256/<sha256 of the file bytes>"}
    return _without_absent({**manifest, "files": files, **changes})


def _catalog(*datasets: str, **changes: Any) -> dict[str, Any]:
    entries = [{"id": name, "path": f"datasets/{name}"} for name in datasets]
    return _without_absent({"schema_version": 1, "datasets": entries, **changes})


def _documents(root: Path, manifest: Any, catalog: Any) -> tuple[Path, Path]:
    paths = []
    for name, value in (("manifest.json", manifest), ("catalog.json", catalog)):
        path = root / name
        path.write_bytes(value if isinstance(value, bytes) else json.dumps(value).encode())
        paths.append(path)
    return paths[0], paths[1]


def _inventory(value: Any) -> dict[str, Any]:
    return {
        "type": type(value).__name__,
        "commit": value.commit,
        "manifest_sha256": value.manifest_sha256,
        "catalog_sha256": value.catalog_sha256,
        "files": [repr(item) for item in value.files],
    }


def _read(inventory: Any, manifest: Any, catalog: Any, commit: str = COMMIT) -> Any:
    with _directory() as root:
        manifest_path, catalog_path = _documents(root, manifest, catalog)
        try:
            return _inventory(
                inventory.read_inventory(manifest_path, catalog_path, expected_commit=commit)
            )
        except Exception as error:
            return _raised(error)


def inventories(inventory: Any) -> dict[str, Any]:
    files = [
        _file("first", "b.csv", "b"),
        _file("second", "a-copy.csv", "a"),
        _file("first", "a.csv", "a"),
    ]
    good = _manifest(files)
    encoded = json.dumps(good).encode()
    datasets = _catalog("first", "second")
    limit = 16 * 1024 * 1024
    read = partial(_read, inventory)
    a = PAYLOADS["a"]

    def changed(index: int, **changes: Any) -> dict[str, Any]:
        entry = _without_absent({**files[index], **changes})
        return _manifest([*files[:index], entry, *files[index + 1 :]])

    cases: dict[str, Any] = {
        "valid": read(good, datasets),
        "valid, at the size limit": read(b" " * (limit - len(encoded)) + encoded, datasets),
        "manifest over the size limit": read(b" " * (limit - len(encoded) + 1) + encoded, datasets),
        "catalogue over the size limit": read(good, b" " * limit + json.dumps(datasets).encode()),
        "byte order mark": read(b"\xef\xbb\xbf" + encoded, datasets),
        "short commit": read(good, datasets, COMMIT[:-1]),
        "uppercase commit": read(good, datasets, COMMIT.upper()),
        "commit and newline": read(good, datasets, COMMIT + "\n"),
        "another commit": read(good, datasets, "f" * 40),
        "invalid manifest JSON": read(b"{", datasets),
        "invalid catalogue JSON": read(good, b"{"),
        "manifest not UTF-8": read(b"\xff", datasets),
        "manifest is a list": read([], datasets),
        "catalogue is a string": read(good, "catalogue"),
        "another key format": read(_manifest(files, key_format="sha256/<digest>"), datasets),
        "no key format": read(_manifest(files, key_format=_ABSENT), datasets),
        "no commit": read(_manifest(files, commit=_ABSENT), datasets),
        "catalogue version 2": read(good, _catalog("first", "second", schema_version=2)),
        "catalogue version true": read(good, _catalog("first", "second", schema_version=True)),
        "catalogue version string": read(good, _catalog("first", "second", schema_version="1")),
        "no catalogue version": read(good, _catalog("first", "second", schema_version=_ABSENT)),
        "empty catalogue": read(good, _catalog()),
        "catalogue datasets not a list": read(good, _catalog(datasets={})),
        "catalogue entry not an object": read(good, _catalog(datasets=["first"])),
        "uppercase dataset ID": read(good, _catalog("First")),
        "dataset ID with an underscore": read(good, _catalog("first_one")),
        "dataset ID with a leading hyphen": read(good, _catalog("-first")),
        "dataset ID with a double hyphen": read(good, _catalog("first--one")),
        "inconsistent dataset path": read(
            good, _catalog(datasets=[{"id": "first", "path": "datasets/second"}])
        ),
        "duplicate dataset": read(good, _catalog("first", "first", "second")),
        "no files": read(_manifest([]), datasets),
        "files not a list": read(_manifest({}), datasets),
        "no file list": read(_manifest(files, files=_ABSENT), datasets),
        "file entry not an object": read(_manifest([["first"]]), datasets),
        "invalid file dataset ID": read(changed(0, dataset_id="First"), datasets),
        "path outside its dataset": read(changed(0, path="datasets/second/raw/b.csv"), datasets),
        "path with ..": read(changed(0, path="datasets/first/raw/../b.csv"), datasets),
        "path with .": read(changed(0, path="datasets/first/./b.csv"), datasets),
        "path with an empty part": read(changed(0, path="datasets/first//b.csv"), datasets),
        "path ending in a slash": read(changed(0, path="datasets/first/raw/"), datasets),
        "path with a backslash": read(changed(0, path="datasets/first/raw\\b.csv"), datasets),
        "path with a control character": read(
            changed(0, path="datasets/first/b\x01.csv"), datasets
        ),
        "path with DEL": read(changed(0, path="datasets/first/b\x7f.csv"), datasets),
        "path with a non-ASCII letter": read(
            changed(0, path="datasets/first/b\u00e9.csv"), datasets
        ),
        "path not a string": read(changed(0, path=7), datasets),
        "duplicate path": read(_manifest([*files, files[0]]), datasets),
        "digest not a string": read(changed(0, sha256=7), datasets),
        "uppercase digest": read(changed(0, sha256=_sha(PAYLOADS["b"]).upper()), datasets),
        "boolean size": read(changed(0, bytes=True), datasets),
        "string size": read(changed(0, bytes="25"), datasets),
        "float size": read(changed(0, bytes=25.0), datasets),
        "negative size": read(changed(0, bytes=-1), datasets),
        "another key": read(changed(0, key="sha256/" + "f" * 64), datasets),
        "no key": read(changed(0, key=_ABSENT), datasets),
        "conflicting sizes": read(changed(1, bytes=len(a) + 1), datasets),
        "catalogue dataset without files": read(good, _catalog("first", "second", "third")),
        "files outside the catalogue": read(good, _catalog("first")),
    }
    with _directory() as root:
        _, catalog_path = _documents(root, good, datasets)
        try:
            inventory.read_inventory(root / "absent.json", catalog_path, expected_commit=COMMIT)
        except Exception as error:
            cases["missing manifest"] = f"raised {type(error).__name__}"
    return cases


def _reconcile(
    inventory: Any, expected: Any, verify_bytes: bool | None, **options: Any
) -> list[Any]:
    log: list[str] = []
    objects = options.pop("objects", {_key(name): PAYLOADS[name] for name in "abcdefgh"})
    stand_in = _Mirror(log, objects, stored=inventory.StoredObject, **options)
    try:
        if verify_bytes is None:
            report = inventory.reconcile(expected, stand_in)
        else:
            report = inventory.reconcile(expected, stand_in, verify_bytes=verify_bytes)
    except Exception as error:
        return [*log, _raised(error)]
    return [*log, report]


def reconciliation(inventory: Any) -> dict[str, Any]:
    files = [
        _file("first", "a.csv", "a"),
        _file("first", "b.csv", "b"),
        _file("second", "a-copy.csv", "a"),
        _file("second", "c.bin", "c"),
        _file("second", "e.txt", "e"),
        _file("third", "h.txt", "h"),
        _file("third", "f.txt", "f"),
        _file("third", "g.txt", "g"),
        _file("third", "d.txt", "d"),
    ]
    with _directory() as root:
        manifest_path, catalog_path = _documents(
            root, _manifest(files), _catalog("first", "second", "third")
        )
        expected = inventory.read_inventory(manifest_path, catalog_path, expected_commit=COMMIT)
    objects = {_key(name): PAYLOADS[name] for name in "abcdefgh"}
    listed = [(key, len(payload)) for key, payload in objects.items()]
    ignored = [
        ("sha256/" + "f" * 64, 3),
        ("sha256/" + "0" * 64, 0),
        ("sha256/short", 5),
        ("sha256/short", 5),
        ("sha256/" + "F" * 64, 1),
        ("sha256/" + "a" * 64 + ".tmp", 1),
        ("sha256", 1),
        ("manifests/latest.json", 2),
    ]
    mixed_listing = [
        (key, 1 if key == _key("d") else size) for key, size in listed if key != _key("c")
    ]
    mixed: dict[str, Any] = {
        "objects": {**objects, _key("b"): PAYLOADS["b"].upper(), _key("g"): b""},
        "listed": [*ignored, *mixed_listing],
        "lengths": {_key("h"): len(PAYLOADS["h"]) + 1},
        "failures": {
            _key("e"): OSError("The connection was reset."),
            _key("f"): inventory.StorageError(_key("f"), "read"),
            _key("g"): FileNotFoundError(_key("g")),
        },
    }
    duplicate = [*listed, listed[0]]
    return {
        "complete, default mode": _reconcile(inventory, expected, None),
        "complete, listing only": _reconcile(
            inventory, expected, False, listed=[*ignored, *listed]
        ),
        "complete, bytes verified": _reconcile(inventory, expected, True),
        "mixed, listing only": _reconcile(inventory, expected, False, **mixed),
        "mixed, bytes verified": _reconcile(inventory, expected, True, **mixed),
        "empty mirror": _reconcile(inventory, expected, True, objects={}),
        "duplicate listing": _reconcile(inventory, expected, False, listed=duplicate),
        "negative listed size": _reconcile(inventory, expected, False, listed=[(_key("a"), -1)]),
        "boolean listed size": _reconcile(inventory, expected, False, listed=[(_key("a"), True)]),
        "string listed size": _reconcile(inventory, expected, False, listed=[(_key("a"), "14")]),
        "unreferenced only": _reconcile(inventory, expected, False, listed=ignored),
    }


# The raw-inventory command.


def raw_inventory_command(inventory: Any, inventory_cli: Any, cli: Any) -> dict[str, Any]:
    cases: dict[str, Any] = {}
    log: list[str] = []
    stored = inventory.StoredObject
    files = [_file("first", "a.csv", "a"), _file("second", "b.csv", "b")]
    complete = _Mirror(log, {_key(name): PAYLOADS[name] for name in "ab"}, stored=stored)
    incomplete = _Mirror(log, {_key("a"): PAYLOADS["a"]}, stored=stored)
    corrupt = _Mirror(log, {_key("a"): PAYLOADS["a"], _key("b"): b"x" * 25}, stored=stored)
    with _directory() as root:
        manifest, catalog = _documents(root, _manifest(files), _catalog("first", "second"))
        documents = ("--manifest", str(manifest), "--catalog", str(catalog))

        def run(
            *argv: str,
            mirror: Any = complete,
            environ: Mapping[str, str] = MIRROR_SETTINGS,
            settings: bool = False,
        ) -> dict[str, Any]:
            """Run the command with ``mirror``, or through the mirror ``settings``."""
            log.clear()

            def open_registry_mirror(*args: Any, **kwargs: Any) -> Any:
                log.append(
                    f"open_registry_mirror({args[0]!r}, {args[1]!r}, {sorted(args[2])}, {kwargs})"
                )
                return mirror

            with _swapped(cli.S3BlobStore, "from_boto3", _Constructor(log, mirror)):
                if settings:
                    result = _command(inventory_cli.main, list(argv), environ, root)
                else:
                    with _swapped(inventory_cli, "open_registry_mirror", open_registry_mirror):
                        result = _command(inventory_cli.main, list(argv), environ, root)
            return {"calls": list(log), **result}

        cases["complete"] = run(*documents, "--commit", COMMIT)
        cases["complete, bytes verified"] = run(*documents, "--commit", COMMIT, "--verify-bytes")
        cases["complete, through the mirror settings"] = run(
            *documents, "--commit", COMMIT, settings=True
        )
        cases["explicit location"] = run(
            *documents,
            "--commit",
            COMMIT,
            "--r2-bucket",
            "example-other",
            "--r2-endpoint",
            OTHER_ENDPOINT,
            environ={},
        )
        cases["incomplete"] = run(*documents, "--commit", COMMIT, mirror=incomplete)
        cases["corrupt, listing only"] = run(*documents, "--commit", COMMIT, mirror=corrupt)
        cases["corrupt, bytes verified"] = run(
            *documents, "--commit", COMMIT, "--verify-bytes", mirror=corrupt
        )
        cases["another commit"] = run(*documents, "--commit", "f" * 40)
        cases["invalid commit"] = run(*documents, "--commit", "HEAD")
        cases["missing manifest"] = run(
            "--manifest", str(root / "absent.json"), "--catalog", str(catalog), "--commit", COMMIT
        )
        denied = RuntimeError(f"AccessDenied for {MIRROR_KEY}")
        listing_failure = _Mirror(log, {}, stored=stored, listing_error=denied)
        cases["listing failure"] = run(*documents, "--commit", COMMIT, mirror=listing_failure)
        cases["no mirror settings"] = run(*documents, "--commit", COMMIT, environ={}, settings=True)
        cases["half a key pair"] = run(
            *documents,
            "--commit",
            COMMIT,
            environ={
                "DPL_MIRROR_BUCKET": "example-mirror",
                "DPL_MIRROR_ENDPOINT": ENDPOINT,
                "DPL_MIRROR_SECRET_ACCESS_KEY": MIRROR_SECRET,
            },
            settings=True,
        )
        cases["no arguments"] = run()
        cases["no commit"] = run(*documents)
        cases["help"] = run("--help")
    return cases


def scenarios(
    mirror: Any, extensions: Any, cli: Any, inventory: Any, inventory_cli: Any
) -> dict[str, Callable[[], Any]]:
    return {
        "pins": partial(pins, mirror),
        "verification": partial(verification, mirror),
        "resolution": partial(resolution, mirror),
        "extension point": partial(extension_point, extensions),
        "raw-data command": partial(raw_data_command, mirror, extensions, cli),
        "registry mirror": partial(registry_mirror, cli),
        "inventories": partial(inventories, inventory),
        "reconciliation": partial(reconciliation, inventory),
        "raw-inventory command": partial(raw_inventory_command, inventory, inventory_cli, cli),
    }


def as_json(value: Any) -> Any:
    """``value`` as JSON data: tuples become lists, and every dictionary keeps its order."""
    return json.loads(json.dumps(value))


# Frozen from the lab: {group: as_json(run()) for group, run in scenarios(...).items()}.
RAW_DATA_USAGE = (
    "usage: data-platform-lab raw-data [-h] (--sha256 SHA256 | --contract CONTRACT)\n"
    "                                  [--size-bytes SIZE_BYTES] [--workspace WORKSPACE]\n"
    "                                  [--backend {offline,r2}] [--cache-root CACHE_ROOT]\n"
    "                                  [--r2-bucket R2_BUCKET] [--r2-endpoint R2_ENDPOINT]\n"
)
"""The raw-data command's usage, with which every argument error begins."""
RAW_INVENTORY_USAGE = (
    "usage: data-platform-lab raw-inventory [-h] --manifest MANIFEST --catalog CATALOG "
    "--commit COMMIT\n"
    "                                       [--r2-bucket R2_BUCKET] [--r2-endpoint "
    "R2_ENDPOINT]\n"
    "                                       [--verify-bytes]\n"
)
"""The raw-inventory command's usage, with which every argument error begins."""
OPENS_THE_MIRROR = (
    'S3BlobStore.from_boto3({"bucket": "example-mirror", "endpoint_url": '
    '"https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com", "region_name": '
    '"auto", "access_key_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "secret_access_key": '
    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "key_prefix": ""})'
)
"""The S3 adapter built from ``MIRROR_SETTINGS``."""
OPENS_ANOTHER_LOCATION = (
    'S3BlobStore.from_boto3({"bucket": "example-other", "endpoint_url": '
    '"https://fedcba9876543210fedcba9876543210.eu.r2.cloudflarestorage.com", "region_name": '
    '"auto", "access_key_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "secret_access_key": '
    '"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "key_prefix": ""})'
)
"""The S3 adapter built for ``--r2-bucket example-other`` and ``OTHER_ENDPOINT``."""
OPENS_WITH_LEGACY_CREDENTIALS = (
    'S3BlobStore.from_boto3({"bucket": "example-mirror", "endpoint_url": '
    '"https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com", "region_name": '
    '"auto", "access_key_id": "cccccccccccccccccccccccccccccccc", "secret_access_key": '
    '"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd", "key_prefix": ""})'
)
"""The S3 adapter built from ``LEGACY_SETTINGS``."""
FROZEN: dict[str, Any] = {
    "pins": {
        "pin of 14 bytes": [
            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
            (
                "RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe60"
                "9', size_bytes=14)"
            ),
        ],
        "pin of 1048579 bytes": [
            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8340e2",
            (
                "RawPin(sha256='dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8340e"
                "2', size_bytes=1048579)"
            ),
        ],
        "pin of 0 bytes": [
            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            (
                "RawPin(sha256='e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b85"
                "5', size_bytes=0)"
            ),
        ],
        "relative path": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "uppercase digest": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "short digest": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "long digest": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "non-hexadecimal digest": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "digest and newline": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "bytes digest": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "no digest": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "negative size": "raised RawDataError: Expected a nonnegative integer file size.",
        "boolean size": "raised RawDataError: Expected a nonnegative integer file size.",
        "float size": "raised RawDataError: Expected a nonnegative integer file size.",
        "string size": "raised RawDataError: Expected a nonnegative integer file size.",
        "no size": "raised RawDataError: Expected a nonnegative integer file size.",
        "zero size": "sha256/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "large size": "sha256/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "describe cache": {
            "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
            "size_bytes": 14,
            "mirror_key": (
                "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
            ),
            "path": (
                "/cache/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
            ),
            "transport": "cache",
        },
        "describe r2": {
            "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
            "size_bytes": 14,
            "mirror_key": (
                "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
            ),
            "path": (
                "/cache/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
            ),
            "transport": "r2",
        },
    },
    "verification": {
        "exact": [
            "read(14)",
            "read(1)",
            None,
        ],
        "exact, copied": [
            "read(14)",
            "write(14)",
            "read(1)",
            None,
        ],
        "empty": [
            "read(1)",
            None,
        ],
        "two chunks, copied": [
            "read(1048576)",
            "write(1048576)",
            "read(3)",
            "write(3)",
            "read(1)",
            None,
        ],
        "short": [
            "read(14)",
            "write(13)",
            "read(1)",
            "raised RawDataError: Raw object length does not match the trusted pin.",
        ],
        "long": [
            "read(14)",
            "write(14)",
            "read(1)",
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin.",
        ],
        "other bytes": [
            "read(14)",
            "write(14)",
            "read(1)",
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin.",
        ],
        "empty expected, one byte": [
            "read(1)",
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin.",
        ],
        "a read longer than asked": [
            "read(14)",
            "raised RawDataError: Raw object length does not match the trusted pin.",
        ],
        "short write": [
            "read(14)",
            "write(14)",
            "raised RawDataError: Incomplete write while staging a raw object.",
        ],
        "write returns nothing": [
            "read(14)",
            "write(14)",
            "raised RawDataError: Incomplete write while staging a raw object.",
        ],
    },
    "resolution": {
        "miss": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "while reading: ['tmp<random>']",
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
                    "size_bytes": 14,
                    "mirror_key": (
                        "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
                    ),
                    "path": (
                        "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                        "f37cfe609"
                    ),
                    "transport": "r2",
                },
            },
            "cached bytes match: True",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
        ],
        "miss, two chunks": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                "8340e2')"
            ),
            "while reading: ['tmp<random>']",
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8340e2",
                    "size_bytes": 1048579,
                    "mirror_key": (
                        "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8340e2"
                    ),
                    "path": (
                        "<cache>/sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc81218"
                        "00f8340e2"
                    ),
                    "transport": "r2",
                },
            },
            "cached bytes match: True",
            (
                "listing: ['sha256/', 'sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2b"
                "c8121800f8340e2']"
            ),
        ],
        "miss, empty object": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                "52b855')"
            ),
            "while reading: ['tmp<random>']",
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                    "size_bytes": 0,
                    "mirror_key": (
                        "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
                    ),
                    "path": (
                        "<cache>/sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991"
                        "b7852b855"
                    ),
                    "transport": "r2",
                },
            },
            "cached bytes match: True",
            (
                "listing: ['sha256/', 'sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca"
                "495991b7852b855']"
            ),
        ],
        "offline miss": [
            "cache_root is the cache: True",
            "raised RawDataError: Raw object is not in the offline cache.",
            "listing: []",
        ],
        "hit": [
            "cache_root is the cache: True",
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
                    "size_bytes": 14,
                    "mirror_key": (
                        "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
                    ),
                    "path": (
                        "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                        "f37cfe609"
                    ),
                    "transport": "cache",
                },
            },
            "cached bytes match: True",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
            "cached entry unchanged: True",
        ],
        "hit, offline": [
            "cache_root is the cache: True",
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
                    "size_bytes": 14,
                    "mirror_key": (
                        "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
                    ),
                    "path": (
                        "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                        "f37cfe609"
                    ),
                    "transport": "cache",
                },
            },
            "cached bytes match: True",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
            "cached entry unchanged: True",
        ],
        "corrupt cache entry": [
            "cache_root is the cache: True",
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin.",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
            "cached entry unchanged: True",
        ],
        "short cache entry": [
            "cache_root is the cache: True",
            "raised RawDataError: Raw object length does not match the trusted pin.",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
            "cached entry unchanged: True",
        ],
        "cache entry is a directory": [
            "cache_root is the cache: True",
            "raised RawDataError: Invalid cached raw object.",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609/']"
            ),
        ],
        "announced length differs": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "while reading: ['tmp<random>']",
            "raised RawDataError: Mirror length does not match the trusted pin.",
            "listing: ['sha256/']",
        ],
        "short object": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "while reading: ['tmp<random>']",
            "raised RawDataError: Raw object length does not match the trusted pin.",
            "listing: ['sha256/']",
        ],
        "long object": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "while reading: ['tmp<random>']",
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin.",
            "listing: ['sha256/']",
        ],
        "corrupt object": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "while reading: ['tmp<random>']",
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin.",
            "listing: ['sha256/']",
        ],
        "missing object": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            (
                "raised FileNotFoundError: sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14a"
                "ab48dfda83f37cfe609"
            ),
            "listing: ['sha256/']",
        ],
        "read failure": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "raised OSError: The connection was reset.",
            "listing: ['sha256/']",
        ],
        "mirror factory failure": [
            "cache_root is the cache: True",
            "mirror_factory()",
            "raised RuntimeError: The mirror is not configured.",
            "listing: []",
        ],
        "another writer, same bytes": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "while reading: ['tmp<random>']",
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
                    "size_bytes": 14,
                    "mirror_key": (
                        "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
                    ),
                    "path": (
                        "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                        "f37cfe609"
                    ),
                    "transport": "r2",
                },
            },
            "cached bytes match: True",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
        ],
        "another writer, corrupt bytes": [
            "cache_root is the cache: True",
            "mirror_factory()",
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            "while reading: ['tmp<random>']",
            "raised RawDataError: Raw object length or SHA-256 does not match the trusted pin.",
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
        ],
        "miss, then hits": [
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
                    "size_bytes": 14,
                    "mirror_key": (
                        "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
                    ),
                    "path": (
                        "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                        "f37cfe609"
                    ),
                    "transport": "r2",
                },
            },
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
                    "size_bytes": 14,
                    "mirror_key": (
                        "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
                    ),
                    "path": (
                        "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                        "f37cfe609"
                    ),
                    "transport": "cache",
                },
            },
            {
                "type": "ResolvedRaw",
                "describe": {
                    "sha256": "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
                    "size_bytes": 14,
                    "mirror_key": (
                        "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609"
                    ),
                    "path": (
                        "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                        "f37cfe609"
                    ),
                    "transport": "cache",
                },
            },
            (
                "listing: ['sha256/', 'sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48"
                "dfda83f37cfe609']"
            ),
        ],
    },
    "extension point": {
        "extension point": "ExtensionPoint('raw contract resolvers')",
        "empty": "raised RegistryError: No raw contract resolver is registered.",
        "loaded": [
            True,
            True,
            "loader()",
        ],
        "the same again": None,
        "another": "raised RegistryError: A raw contract resolver is already registered.",
        "error classes": [
            "RegistryError",
            "RuntimeError",
            "Exception",
            "BaseException",
            "object",
        ],
        "still the first": True,
    },
    "raw-data command": {
        "offline hit": {
            "calls": [],
            "exit": None,
            "stdout": (
                '{"mirror_key": "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83'
                'f37cfe609", "path": "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a'
                '14aab48dfda83f37cfe609", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "transport": "cache"}\n'
            ),
            "stderr": "",
        },
        "offline miss": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "r2 hit without settings": {
            "calls": [],
            "exit": None,
            "stdout": (
                '{"mirror_key": "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83'
                'f37cfe609", "path": "<cache>/sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a'
                '14aab48dfda83f37cfe609", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "transport": "cache"}\n'
            ),
            "stderr": "",
        },
        "r2 miss without settings": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "r2 miss": {
            "calls": [
                OPENS_THE_MIRROR,
                (
                    "open_reader('sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497"
                    "e1dc1db3ef')"
                ),
            ],
            "exit": None,
            "stdout": (
                '{"mirror_key": "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e'
                '1dc1db3ef", "path": "<cache>/sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9'
                '641c4c032497e1dc1db3ef", "sha256": '
                '"d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "transport": "r2"}\n'
            ),
            "stderr": "",
        },
        "r2 hit after the miss": {
            "calls": [],
            "exit": None,
            "stdout": (
                '{"mirror_key": "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e'
                '1dc1db3ef", "path": "<cache>/sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9'
                '641c4c032497e1dc1db3ef", "sha256": '
                '"d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "transport": "cache"}\n'
            ),
            "stderr": "",
        },
        "r2 miss, two chunks, explicit location": {
            "calls": [
                OPENS_ANOTHER_LOCATION,
                (
                    "open_reader('sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121"
                    "800f8340e2')"
                ),
            ],
            "exit": None,
            "stdout": (
                '{"mirror_key": "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc81218'
                '00f8340e2", "path": "<cache>/sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc9'
                '3042b2bc8121800f8340e2", "sha256": '
                '"dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8340e2", '
                '"size_bytes": 1048579, "transport": "r2"}\n'
            ),
            "stderr": "",
        },
        "r2 miss, legacy credentials": {
            "calls": [
                OPENS_WITH_LEGACY_CREDENTIALS,
                (
                    "open_reader('sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133"
                    "e83de83274')"
                ),
            ],
            "exit": None,
            "stdout": (
                '{"mirror_key": "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e'
                '83de83274", "path": "<cache>/sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903'
                '057f6bdfe133e83de83274", "sha256": '
                '"2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de83274", '
                '"size_bytes": 14, "transport": "r2"}\n'
            ),
            "stderr": "",
        },
        "r2 construction failure": {
            "calls": [
                OPENS_THE_MIRROR,
            ],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "r2 read failure": {
            "calls": [
                OPENS_THE_MIRROR,
                (
                    "open_reader('sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e"
                    "3006bd2329')"
                ),
            ],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "invalid pin": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "negative size": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "wrong size, cached": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "location without r2": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + ("data-platform-lab raw-data: error: R2 location settings require --backend r2.\n"),
        },
        "endpoint without r2": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + ("data-platform-lab raw-data: error: R2 location settings require --backend r2.\n"),
        },
        "sha256 without size": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + (
                "data-platform-lab raw-data: error: --sha256 requires --size-bytes and "
                "excludes --workspace.\n"
            ),
        },
        "sha256 and workspace": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + (
                "data-platform-lab raw-data: error: --sha256 requires --size-bytes and "
                "excludes --workspace.\n"
            ),
        },
        "contract without workspace": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + (
                "data-platform-lab raw-data: error: --contract requires --workspace and "
                "excludes --size-bytes.\n"
            ),
        },
        "contract and size": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + (
                "data-platform-lab raw-data: error: --contract requires --workspace and "
                "excludes --size-bytes.\n"
            ),
        },
        "no selection": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + (
                "data-platform-lab raw-data: error: one of the arguments --sha256 --contract "
                "is required\n"
            ),
        },
        "both selections": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + (
                "data-platform-lab raw-data: error: argument --contract: not allowed with "
                "argument --sha256\n"
            ),
        },
        "invalid size": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + (
                "data-platform-lab raw-data: error: argument --size-bytes: invalid int value: "
                "'four'\n"
            ),
        },
        "unknown argument": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_DATA_USAGE
            + ("data-platform-lab raw-data: error: unrecognized arguments: --verbose\n"),
        },
        "help": {
            "calls": [],
            "exit": 0,
            "stdout": RAW_DATA_USAGE
            + (
                "\n"
                "options:\n"
                "  -h, --help            show this help message and exit\n"
                "  --sha256 SHA256\n"
                "  --contract CONTRACT\n"
                "  --size-bytes SIZE_BYTES\n"
                "  --workspace WORKSPACE\n"
                "  --backend {offline,r2}\n"
                "  --cache-root CACHE_ROOT\n"
                "  --r2-bucket R2_BUCKET\n"
                "  --r2-endpoint R2_ENDPOINT\n"
            ),
            "stderr": "",
        },
        "contracts without a resolver": {
            "calls": [],
            "exit": "raised RegistryError: No raw contract resolver is registered.",
            "stdout": "",
            "stderr": "",
        },
        "contracts, offline": {
            "calls": [
                "resolve(RawResolver, ['contracts/b.json', 'contracts/a.json'], 'workspace')",
            ],
            "exit": None,
            "stdout": (
                '{"contracts": ["contracts/b.json", "contracts/a.json"], "transports": '
                '["cache", "cache", "cache"]}\n'
            ),
            "stderr": "",
        },
        "contracts, r2": {
            "calls": [
                "resolve(RawResolver, ['contracts/b.json', 'contracts/a.json'], 'workspace')",
                OPENS_THE_MIRROR,
                (
                    "open_reader('sha256/e04d324674643867606be416948587e1149d50fa111da6a110823f"
                    "dcdefae22a')"
                ),
                (
                    "open_reader('sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b6"
                    "0b1c5aa439')"
                ),
            ],
            "exit": None,
            "stdout": (
                '{"contracts": ["contracts/b.json", "contracts/a.json"], "transports": '
                '["cache", "r2", "r2"]}\n'
            ),
            "stderr": "",
        },
        "contracts, offline miss": {
            "calls": [
                "resolve(RawResolver, ['contracts/b.json', 'contracts/a.json'], 'workspace')",
            ],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "contracts, resolver failure": {
            "calls": [
                "resolve(RawResolver, ['contracts/b.json', 'contracts/a.json'], 'workspace')",
            ],
            "exit": 1,
            "stdout": "",
            "stderr": "Raw resolution failed; check the trusted pin, cache and mirror access.\n",
        },
        "default cache root": {
            "calls": [
                "RawResolver(<home>/.cache/dpl/raw, mirror_factory=None)",
                "resolve(sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609)",
            ],
            "exit": None,
            "stdout": '{"resolved": "by the stand-in"}\n',
            "stderr": "",
        },
        "default cache root, r2": {
            "calls": [
                "RawResolver(<home>/.cache/dpl/raw, mirror_factory=a factory)",
                "resolve(sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609)",
            ],
            "exit": None,
            "stdout": '{"resolved": "by the stand-in"}\n',
            "stderr": "",
        },
        "cache listing": [
            "sha256/",
            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de83274",
            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5aa439",
            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef",
            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609",
            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8340e2",
            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdefae22a",
        ],
    },
    "registry mirror": {
        "settings": [
            OPENS_THE_MIRROR,
            "returned 'the S3 adapter'",
        ],
        "explicit location": [
            OPENS_ANOTHER_LOCATION,
            "returned 'the S3 adapter'",
        ],
        "explicit location over settings": [
            OPENS_ANOTHER_LOCATION,
            "returned 'the S3 adapter'",
        ],
        "account endpoint": [
            OPENS_THE_MIRROR,
            "returned 'the S3 adapter'",
        ],
        "legacy credentials": [
            OPENS_WITH_LEGACY_CREDENTIALS,
            "returned 'the S3 adapter'",
        ],
        "legacy credentials refused": [
            "raised ConfigurationError: Object storage role raw-mirror-read is not usable.",
            (
                "Object storage role raw-mirror-read is not usable.; missing: "
                "DPL_MIRROR_ACCESS_KEY_ID, DPL_MIRROR_SECRET_ACCESS_KEY\n"
            ),
        ],
        "curated settings only": [
            "raised ConfigurationError: Object storage role raw-mirror-read is not usable.",
            (
                "Object storage role raw-mirror-read is not usable.; missing: "
                "DPL_MIRROR_BUCKET, DPL_MIRROR_ENDPOINT, DPL_MIRROR_ACCESS_KEY_ID, "
                "DPL_MIRROR_SECRET_ACCESS_KEY\n"
            ),
        ],
        "nothing": [
            "raised ConfigurationError: Object storage role raw-mirror-read is not usable.",
            (
                "Object storage role raw-mirror-read is not usable.; missing: "
                "DPL_MIRROR_BUCKET, DPL_MIRROR_ENDPOINT, DPL_MIRROR_ACCESS_KEY_ID, "
                "DPL_MIRROR_SECRET_ACCESS_KEY\n"
            ),
        ],
        "half a key pair": [
            "raised ConfigurationError: Object storage role raw-mirror-read is not usable.",
            (
                "Object storage role raw-mirror-read is not usable.; missing: "
                "DPL_MIRROR_SECRET_ACCESS_KEY\n"
            ),
        ],
        "invalid endpoint": [
            "raised ConfigurationError: Object storage role raw-mirror-read is not usable.",
            "Object storage role raw-mirror-read is not usable.; invalid: DPL_MIRROR_ENDPOINT\n",
        ],
    },
    "inventories": {
        "valid": {
            "type": "Inventory",
            "commit": "0123456789abcdef0123456789abcdef01234567",
            "manifest_sha256": "f3507649d1c7b1d54ca2daec8641f119e30a34847a52a7759edc1b2ba43aec22",
            "catalog_sha256": "27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf",
            "files": [
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/raw/a.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/raw/b.csv', "
                    "pin=RawPin(sha256='d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e"
                    "1dc1db3ef', size_bytes=24))"
                ),
                (
                    "InventoryFile(dataset_id='second', path='datasets/second/raw/a-copy.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
            ],
        },
        "valid, at the size limit": {
            "type": "Inventory",
            "commit": "0123456789abcdef0123456789abcdef01234567",
            "manifest_sha256": "c5ff2b2771037668ee996944cd743faed69a953a9b7c48c703526cc025d547d3",
            "catalog_sha256": "27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf",
            "files": [
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/raw/a.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/raw/b.csv', "
                    "pin=RawPin(sha256='d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e"
                    "1dc1db3ef', size_bytes=24))"
                ),
                (
                    "InventoryFile(dataset_id='second', path='datasets/second/raw/a-copy.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
            ],
        },
        "manifest over the size limit": (
            "raised RawDataError: Inventory document exceeds the supported size."
        ),
        "catalogue over the size limit": (
            "raised RawDataError: Inventory document exceeds the supported size."
        ),
        "byte order mark": {
            "type": "Inventory",
            "commit": "0123456789abcdef0123456789abcdef01234567",
            "manifest_sha256": "d687130f599c15ee85927dcfa3558f2b59385ff106420268a0f6fce19fb5701d",
            "catalog_sha256": "27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf",
            "files": [
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/raw/a.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/raw/b.csv', "
                    "pin=RawPin(sha256='d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e"
                    "1dc1db3ef', size_bytes=24))"
                ),
                (
                    "InventoryFile(dataset_id='second', path='datasets/second/raw/a-copy.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
            ],
        },
        "short commit": (
            "raised RawDataError: Select an independently trusted full registry commit."
        ),
        "uppercase commit": (
            "raised RawDataError: Select an independently trusted full registry commit."
        ),
        "commit and newline": (
            "raised RawDataError: Select an independently trusted full registry commit."
        ),
        "another commit": (
            "raised RawDataError: Mirror inventory commit or key format does not match."
        ),
        "invalid manifest JSON": "raised RawDataError: Invalid inventory or catalogue JSON.",
        "invalid catalogue JSON": "raised RawDataError: Invalid inventory or catalogue JSON.",
        "manifest not UTF-8": "raised RawDataError: Invalid inventory or catalogue JSON.",
        "manifest is a list": "raised RawDataError: Invalid inventory or catalogue JSON.",
        "catalogue is a string": "raised RawDataError: Invalid inventory or catalogue JSON.",
        "another key format": (
            "raised RawDataError: Mirror inventory commit or key format does not match."
        ),
        "no key format": (
            "raised RawDataError: Mirror inventory commit or key format does not match."
        ),
        "no commit": "raised RawDataError: Mirror inventory commit or key format does not match.",
        "catalogue version 2": "raised RawDataError: Unsupported canonical catalogue version.",
        "catalogue version true": "raised RawDataError: Unsupported canonical catalogue version.",
        "catalogue version string": (
            "raised RawDataError: Unsupported canonical catalogue version."
        ),
        "no catalogue version": "raised RawDataError: Unsupported canonical catalogue version.",
        "empty catalogue": "raised RawDataError: Expected a nonempty canonical catalogue.",
        "catalogue datasets not a list": (
            "raised RawDataError: Expected a nonempty canonical catalogue."
        ),
        "catalogue entry not an object": "raised RawDataError: Expected an inventory JSON object.",
        "uppercase dataset ID": "raised RawDataError: Invalid canonical dataset ID.",
        "dataset ID with an underscore": "raised RawDataError: Invalid canonical dataset ID.",
        "dataset ID with a leading hyphen": "raised RawDataError: Invalid canonical dataset ID.",
        "dataset ID with a double hyphen": "raised RawDataError: Invalid canonical dataset ID.",
        "inconsistent dataset path": (
            "raised RawDataError: Duplicate or inconsistent canonical catalogue entry."
        ),
        "duplicate dataset": (
            "raised RawDataError: Duplicate or inconsistent canonical catalogue entry."
        ),
        "no files": "raised RawDataError: Expected a nonempty inventory file list.",
        "files not a list": "raised RawDataError: Expected a nonempty inventory file list.",
        "no file list": "raised RawDataError: Expected a nonempty inventory file list.",
        "file entry not an object": "raised RawDataError: Expected an inventory JSON object.",
        "invalid file dataset ID": "raised RawDataError: Invalid canonical dataset ID.",
        "path outside its dataset": (
            "raised RawDataError: Invalid or duplicate canonical inventory file."
        ),
        "path with ..": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "path with .": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "path with an empty part": (
            "raised RawDataError: Invalid or duplicate canonical inventory file."
        ),
        "path ending in a slash": (
            "raised RawDataError: Invalid or duplicate canonical inventory file."
        ),
        "path with a backslash": (
            "raised RawDataError: Invalid or duplicate canonical inventory file."
        ),
        "path with a control character": (
            "raised RawDataError: Invalid or duplicate canonical inventory file."
        ),
        "path with DEL": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "path with a non-ASCII letter": {
            "type": "Inventory",
            "commit": "0123456789abcdef0123456789abcdef01234567",
            "manifest_sha256": "b561106bf03b82f8f33d5dc5d20fe0e05d26a73f684c2eb291b8b9f5b48fedf5",
            "catalog_sha256": "27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf",
            "files": [
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/bé.csv', "
                    "pin=RawPin(sha256='d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e"
                    "1dc1db3ef', size_bytes=24))"
                ),
                (
                    "InventoryFile(dataset_id='first', path='datasets/first/raw/a.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
                (
                    "InventoryFile(dataset_id='second', path='datasets/second/raw/a-copy.csv', "
                    "pin=RawPin(sha256='d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83"
                    "f37cfe609', size_bytes=14))"
                ),
            ],
        },
        "path not a string": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "duplicate path": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "digest not a string": (
            "raised RawDataError: Invalid or duplicate canonical inventory file."
        ),
        "uppercase digest": "raised RawDataError: Expected a lowercase SHA-256 digest.",
        "boolean size": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "string size": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "float size": "raised RawDataError: Invalid or duplicate canonical inventory file.",
        "negative size": "raised RawDataError: Expected a nonnegative integer file size.",
        "another key": "raised RawDataError: Inventory key does not match the pinned digest.",
        "no key": "raised RawDataError: Inventory key does not match the pinned digest.",
        "conflicting sizes": (
            "raised RawDataError: Conflicting sizes for the same content-addressed object."
        ),
        "catalogue dataset without files": (
            "raised RawDataError: Inventory does not cover the exact canonical catalogue."
        ),
        "files outside the catalogue": (
            "raised RawDataError: Inventory does not cover the exact canonical catalogue."
        ),
        "missing manifest": "raised FileNotFoundError",
    },
    "reconciliation": {
        "complete, default mode": [
            "list_objects('sha256')",
            {
                "schema_version": 1,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "expected_manifest_sha256": (
                    "a263865c12a5d96fba55412b100a12a827f8f2378449c90db943c19dac6a7dfd"
                ),
                "expected_catalog_sha256": (
                    "6d0bcf5448daf3850c57ef2c6ba696949840462558c6dd5cd286c33d81e78c51"
                ),
                "verification_mode": "listing_size",
                "complete": True,
                "all_bytes_verified": False,
                "dataset_count": 3,
                "complete_dataset_count": 3,
                "file_count": 9,
                "unique_object_count": 8,
                "expected_unique_bytes": 1048671,
                "object_status_counts": {
                    "size_matched": 8,
                },
                "unreferenced_mirror_objects": 0,
                "objects": [
                    {
                        "key": (
                            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de"
                            "83274"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006b"
                            "d2329"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5"
                            "aa439"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1"
                            "db3ef"
                        ),
                        "expected_bytes": 24,
                        "listed_bytes": 24,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37c"
                            "fe609"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8"
                            "340e2"
                        ),
                        "expected_bytes": 1048579,
                        "listed_bytes": 1048579,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdef"
                            "ae22a"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b785"
                            "2b855"
                        ),
                        "expected_bytes": 0,
                        "listed_bytes": 0,
                        "status": "size_matched",
                    },
                ],
                "datasets": [
                    {
                        "dataset_id": "first",
                        "files": 2,
                        "bytes": 38,
                        "complete": True,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/first/raw/a.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/first/raw/b.csv",
                                "sha256": (
                                    "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                                    "1db3ef"
                                ),
                                "size_bytes": 24,
                                "status": "size_matched",
                            },
                        ],
                    },
                    {
                        "dataset_id": "second",
                        "files": 3,
                        "bytes": 1048607,
                        "complete": True,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 3,
                        },
                        "inputs": [
                            {
                                "path": "datasets/second/raw/a-copy.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/second/raw/c.bin",
                                "sha256": (
                                    "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                                    "8340e2"
                                ),
                                "size_bytes": 1048579,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/second/raw/e.txt",
                                "sha256": (
                                    "2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                                    "e83274"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                        ],
                    },
                    {
                        "dataset_id": "third",
                        "files": 4,
                        "bytes": 40,
                        "complete": True,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 4,
                        },
                        "inputs": [
                            {
                                "path": "datasets/third/raw/d.txt",
                                "sha256": (
                                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                                    "52b855"
                                ),
                                "size_bytes": 0,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/f.txt",
                                "sha256": (
                                    "384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                                    "bd2329"
                                ),
                                "size_bytes": 13,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/g.txt",
                                "sha256": (
                                    "e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                                    "fae22a"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/h.txt",
                                "sha256": (
                                    "7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                                    "5aa439"
                                ),
                                "size_bytes": 13,
                                "status": "size_matched",
                            },
                        ],
                    },
                ],
            },
        ],
        "complete, listing only": [
            "list_objects('sha256')",
            {
                "schema_version": 1,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "expected_manifest_sha256": (
                    "a263865c12a5d96fba55412b100a12a827f8f2378449c90db943c19dac6a7dfd"
                ),
                "expected_catalog_sha256": (
                    "6d0bcf5448daf3850c57ef2c6ba696949840462558c6dd5cd286c33d81e78c51"
                ),
                "verification_mode": "listing_size",
                "complete": True,
                "all_bytes_verified": False,
                "dataset_count": 3,
                "complete_dataset_count": 3,
                "file_count": 9,
                "unique_object_count": 8,
                "expected_unique_bytes": 1048671,
                "object_status_counts": {
                    "size_matched": 8,
                },
                "unreferenced_mirror_objects": 2,
                "objects": [
                    {
                        "key": (
                            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de"
                            "83274"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006b"
                            "d2329"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5"
                            "aa439"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1"
                            "db3ef"
                        ),
                        "expected_bytes": 24,
                        "listed_bytes": 24,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37c"
                            "fe609"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8"
                            "340e2"
                        ),
                        "expected_bytes": 1048579,
                        "listed_bytes": 1048579,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdef"
                            "ae22a"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b785"
                            "2b855"
                        ),
                        "expected_bytes": 0,
                        "listed_bytes": 0,
                        "status": "size_matched",
                    },
                ],
                "datasets": [
                    {
                        "dataset_id": "first",
                        "files": 2,
                        "bytes": 38,
                        "complete": True,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/first/raw/a.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/first/raw/b.csv",
                                "sha256": (
                                    "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                                    "1db3ef"
                                ),
                                "size_bytes": 24,
                                "status": "size_matched",
                            },
                        ],
                    },
                    {
                        "dataset_id": "second",
                        "files": 3,
                        "bytes": 1048607,
                        "complete": True,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 3,
                        },
                        "inputs": [
                            {
                                "path": "datasets/second/raw/a-copy.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/second/raw/c.bin",
                                "sha256": (
                                    "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                                    "8340e2"
                                ),
                                "size_bytes": 1048579,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/second/raw/e.txt",
                                "sha256": (
                                    "2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                                    "e83274"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                        ],
                    },
                    {
                        "dataset_id": "third",
                        "files": 4,
                        "bytes": 40,
                        "complete": True,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 4,
                        },
                        "inputs": [
                            {
                                "path": "datasets/third/raw/d.txt",
                                "sha256": (
                                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                                    "52b855"
                                ),
                                "size_bytes": 0,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/f.txt",
                                "sha256": (
                                    "384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                                    "bd2329"
                                ),
                                "size_bytes": 13,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/g.txt",
                                "sha256": (
                                    "e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                                    "fae22a"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/h.txt",
                                "sha256": (
                                    "7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                                    "5aa439"
                                ),
                                "size_bytes": 13,
                                "status": "size_matched",
                            },
                        ],
                    },
                ],
            },
        ],
        "complete, bytes verified": [
            "list_objects('sha256')",
            (
                "open_reader('sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                "e83274')"
            ),
            (
                "open_reader('sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                "bd2329')"
            ),
            (
                "open_reader('sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                "5aa439')"
            ),
            (
                "open_reader('sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                "1db3ef')"
            ),
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            (
                "open_reader('sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                "8340e2')"
            ),
            (
                "open_reader('sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                "fae22a')"
            ),
            (
                "open_reader('sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                "52b855')"
            ),
            {
                "schema_version": 1,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "expected_manifest_sha256": (
                    "a263865c12a5d96fba55412b100a12a827f8f2378449c90db943c19dac6a7dfd"
                ),
                "expected_catalog_sha256": (
                    "6d0bcf5448daf3850c57ef2c6ba696949840462558c6dd5cd286c33d81e78c51"
                ),
                "verification_mode": "sha256",
                "complete": True,
                "all_bytes_verified": True,
                "dataset_count": 3,
                "complete_dataset_count": 3,
                "file_count": 9,
                "unique_object_count": 8,
                "expected_unique_bytes": 1048671,
                "object_status_counts": {
                    "verified": 8,
                },
                "unreferenced_mirror_objects": 0,
                "objects": [
                    {
                        "key": (
                            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de"
                            "83274"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006b"
                            "d2329"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5"
                            "aa439"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1"
                            "db3ef"
                        ),
                        "expected_bytes": 24,
                        "listed_bytes": 24,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37c"
                            "fe609"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8"
                            "340e2"
                        ),
                        "expected_bytes": 1048579,
                        "listed_bytes": 1048579,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdef"
                            "ae22a"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b785"
                            "2b855"
                        ),
                        "expected_bytes": 0,
                        "listed_bytes": 0,
                        "status": "verified",
                    },
                ],
                "datasets": [
                    {
                        "dataset_id": "first",
                        "files": 2,
                        "bytes": 38,
                        "complete": True,
                        "all_bytes_verified": True,
                        "status_counts": {
                            "verified": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/first/raw/a.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/first/raw/b.csv",
                                "sha256": (
                                    "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                                    "1db3ef"
                                ),
                                "size_bytes": 24,
                                "status": "verified",
                            },
                        ],
                    },
                    {
                        "dataset_id": "second",
                        "files": 3,
                        "bytes": 1048607,
                        "complete": True,
                        "all_bytes_verified": True,
                        "status_counts": {
                            "verified": 3,
                        },
                        "inputs": [
                            {
                                "path": "datasets/second/raw/a-copy.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/second/raw/c.bin",
                                "sha256": (
                                    "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                                    "8340e2"
                                ),
                                "size_bytes": 1048579,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/second/raw/e.txt",
                                "sha256": (
                                    "2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                                    "e83274"
                                ),
                                "size_bytes": 14,
                                "status": "verified",
                            },
                        ],
                    },
                    {
                        "dataset_id": "third",
                        "files": 4,
                        "bytes": 40,
                        "complete": True,
                        "all_bytes_verified": True,
                        "status_counts": {
                            "verified": 4,
                        },
                        "inputs": [
                            {
                                "path": "datasets/third/raw/d.txt",
                                "sha256": (
                                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                                    "52b855"
                                ),
                                "size_bytes": 0,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/third/raw/f.txt",
                                "sha256": (
                                    "384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                                    "bd2329"
                                ),
                                "size_bytes": 13,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/third/raw/g.txt",
                                "sha256": (
                                    "e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                                    "fae22a"
                                ),
                                "size_bytes": 14,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/third/raw/h.txt",
                                "sha256": (
                                    "7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                                    "5aa439"
                                ),
                                "size_bytes": 13,
                                "status": "verified",
                            },
                        ],
                    },
                ],
            },
        ],
        "mixed, listing only": [
            "list_objects('sha256')",
            {
                "schema_version": 1,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "expected_manifest_sha256": (
                    "a263865c12a5d96fba55412b100a12a827f8f2378449c90db943c19dac6a7dfd"
                ),
                "expected_catalog_sha256": (
                    "6d0bcf5448daf3850c57ef2c6ba696949840462558c6dd5cd286c33d81e78c51"
                ),
                "verification_mode": "listing_size",
                "complete": False,
                "all_bytes_verified": False,
                "dataset_count": 3,
                "complete_dataset_count": 1,
                "file_count": 9,
                "unique_object_count": 8,
                "expected_unique_bytes": 1048671,
                "object_status_counts": {
                    "missing": 1,
                    "size_matched": 6,
                    "size_mismatch": 1,
                },
                "unreferenced_mirror_objects": 2,
                "objects": [
                    {
                        "key": (
                            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de"
                            "83274"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006b"
                            "d2329"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5"
                            "aa439"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1"
                            "db3ef"
                        ),
                        "expected_bytes": 24,
                        "listed_bytes": 24,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37c"
                            "fe609"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8"
                            "340e2"
                        ),
                        "expected_bytes": 1048579,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdef"
                            "ae22a"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "size_matched",
                    },
                    {
                        "key": (
                            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b785"
                            "2b855"
                        ),
                        "expected_bytes": 0,
                        "listed_bytes": 1,
                        "status": "size_mismatch",
                    },
                ],
                "datasets": [
                    {
                        "dataset_id": "first",
                        "files": 2,
                        "bytes": 38,
                        "complete": True,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/first/raw/a.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/first/raw/b.csv",
                                "sha256": (
                                    "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                                    "1db3ef"
                                ),
                                "size_bytes": 24,
                                "status": "size_matched",
                            },
                        ],
                    },
                    {
                        "dataset_id": "second",
                        "files": 3,
                        "bytes": 1048607,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 1,
                            "size_matched": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/second/raw/a-copy.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/second/raw/c.bin",
                                "sha256": (
                                    "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                                    "8340e2"
                                ),
                                "size_bytes": 1048579,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/second/raw/e.txt",
                                "sha256": (
                                    "2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                                    "e83274"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                        ],
                    },
                    {
                        "dataset_id": "third",
                        "files": 4,
                        "bytes": 40,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "size_matched": 3,
                            "size_mismatch": 1,
                        },
                        "inputs": [
                            {
                                "path": "datasets/third/raw/d.txt",
                                "sha256": (
                                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                                    "52b855"
                                ),
                                "size_bytes": 0,
                                "status": "size_mismatch",
                            },
                            {
                                "path": "datasets/third/raw/f.txt",
                                "sha256": (
                                    "384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                                    "bd2329"
                                ),
                                "size_bytes": 13,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/g.txt",
                                "sha256": (
                                    "e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                                    "fae22a"
                                ),
                                "size_bytes": 14,
                                "status": "size_matched",
                            },
                            {
                                "path": "datasets/third/raw/h.txt",
                                "sha256": (
                                    "7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                                    "5aa439"
                                ),
                                "size_bytes": 13,
                                "status": "size_matched",
                            },
                        ],
                    },
                ],
            },
        ],
        "mixed, bytes verified": [
            "list_objects('sha256')",
            (
                "open_reader('sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                "e83274')"
            ),
            (
                "open_reader('sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                "bd2329')"
            ),
            (
                "open_reader('sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                "5aa439')"
            ),
            (
                "open_reader('sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                "1db3ef')"
            ),
            (
                "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                "cfe609')"
            ),
            (
                "open_reader('sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                "fae22a')"
            ),
            {
                "schema_version": 1,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "expected_manifest_sha256": (
                    "a263865c12a5d96fba55412b100a12a827f8f2378449c90db943c19dac6a7dfd"
                ),
                "expected_catalog_sha256": (
                    "6d0bcf5448daf3850c57ef2c6ba696949840462558c6dd5cd286c33d81e78c51"
                ),
                "verification_mode": "sha256",
                "complete": False,
                "all_bytes_verified": False,
                "dataset_count": 3,
                "complete_dataset_count": 0,
                "file_count": 9,
                "unique_object_count": 8,
                "expected_unique_bytes": 1048671,
                "object_status_counts": {
                    "checksum_mismatch": 1,
                    "missing": 2,
                    "read_error": 2,
                    "size_mismatch": 2,
                    "verified": 1,
                },
                "unreferenced_mirror_objects": 2,
                "objects": [
                    {
                        "key": (
                            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de"
                            "83274"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "read_error",
                    },
                    {
                        "key": (
                            "sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006b"
                            "d2329"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "read_error",
                    },
                    {
                        "key": (
                            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5"
                            "aa439"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": 13,
                        "status": "size_mismatch",
                    },
                    {
                        "key": (
                            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1"
                            "db3ef"
                        ),
                        "expected_bytes": 24,
                        "listed_bytes": 24,
                        "status": "checksum_mismatch",
                    },
                    {
                        "key": (
                            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37c"
                            "fe609"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "verified",
                    },
                    {
                        "key": (
                            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8"
                            "340e2"
                        ),
                        "expected_bytes": 1048579,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdef"
                            "ae22a"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": 14,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b785"
                            "2b855"
                        ),
                        "expected_bytes": 0,
                        "listed_bytes": 1,
                        "status": "size_mismatch",
                    },
                ],
                "datasets": [
                    {
                        "dataset_id": "first",
                        "files": 2,
                        "bytes": 38,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "checksum_mismatch": 1,
                            "verified": 1,
                        },
                        "inputs": [
                            {
                                "path": "datasets/first/raw/a.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/first/raw/b.csv",
                                "sha256": (
                                    "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                                    "1db3ef"
                                ),
                                "size_bytes": 24,
                                "status": "checksum_mismatch",
                            },
                        ],
                    },
                    {
                        "dataset_id": "second",
                        "files": 3,
                        "bytes": 1048607,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 1,
                            "read_error": 1,
                            "verified": 1,
                        },
                        "inputs": [
                            {
                                "path": "datasets/second/raw/a-copy.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "verified",
                            },
                            {
                                "path": "datasets/second/raw/c.bin",
                                "sha256": (
                                    "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                                    "8340e2"
                                ),
                                "size_bytes": 1048579,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/second/raw/e.txt",
                                "sha256": (
                                    "2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                                    "e83274"
                                ),
                                "size_bytes": 14,
                                "status": "read_error",
                            },
                        ],
                    },
                    {
                        "dataset_id": "third",
                        "files": 4,
                        "bytes": 40,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 1,
                            "read_error": 1,
                            "size_mismatch": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/third/raw/d.txt",
                                "sha256": (
                                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                                    "52b855"
                                ),
                                "size_bytes": 0,
                                "status": "size_mismatch",
                            },
                            {
                                "path": "datasets/third/raw/f.txt",
                                "sha256": (
                                    "384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                                    "bd2329"
                                ),
                                "size_bytes": 13,
                                "status": "read_error",
                            },
                            {
                                "path": "datasets/third/raw/g.txt",
                                "sha256": (
                                    "e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                                    "fae22a"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/third/raw/h.txt",
                                "sha256": (
                                    "7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                                    "5aa439"
                                ),
                                "size_bytes": 13,
                                "status": "size_mismatch",
                            },
                        ],
                    },
                ],
            },
        ],
        "empty mirror": [
            "list_objects('sha256')",
            {
                "schema_version": 1,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "expected_manifest_sha256": (
                    "a263865c12a5d96fba55412b100a12a827f8f2378449c90db943c19dac6a7dfd"
                ),
                "expected_catalog_sha256": (
                    "6d0bcf5448daf3850c57ef2c6ba696949840462558c6dd5cd286c33d81e78c51"
                ),
                "verification_mode": "sha256",
                "complete": False,
                "all_bytes_verified": False,
                "dataset_count": 3,
                "complete_dataset_count": 0,
                "file_count": 9,
                "unique_object_count": 8,
                "expected_unique_bytes": 1048671,
                "object_status_counts": {
                    "missing": 8,
                },
                "unreferenced_mirror_objects": 0,
                "objects": [
                    {
                        "key": (
                            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de"
                            "83274"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006b"
                            "d2329"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5"
                            "aa439"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1"
                            "db3ef"
                        ),
                        "expected_bytes": 24,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37c"
                            "fe609"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8"
                            "340e2"
                        ),
                        "expected_bytes": 1048579,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdef"
                            "ae22a"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b785"
                            "2b855"
                        ),
                        "expected_bytes": 0,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                ],
                "datasets": [
                    {
                        "dataset_id": "first",
                        "files": 2,
                        "bytes": 38,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/first/raw/a.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/first/raw/b.csv",
                                "sha256": (
                                    "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                                    "1db3ef"
                                ),
                                "size_bytes": 24,
                                "status": "missing",
                            },
                        ],
                    },
                    {
                        "dataset_id": "second",
                        "files": 3,
                        "bytes": 1048607,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 3,
                        },
                        "inputs": [
                            {
                                "path": "datasets/second/raw/a-copy.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/second/raw/c.bin",
                                "sha256": (
                                    "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                                    "8340e2"
                                ),
                                "size_bytes": 1048579,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/second/raw/e.txt",
                                "sha256": (
                                    "2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                                    "e83274"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                        ],
                    },
                    {
                        "dataset_id": "third",
                        "files": 4,
                        "bytes": 40,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 4,
                        },
                        "inputs": [
                            {
                                "path": "datasets/third/raw/d.txt",
                                "sha256": (
                                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                                    "52b855"
                                ),
                                "size_bytes": 0,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/third/raw/f.txt",
                                "sha256": (
                                    "384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                                    "bd2329"
                                ),
                                "size_bytes": 13,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/third/raw/g.txt",
                                "sha256": (
                                    "e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                                    "fae22a"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/third/raw/h.txt",
                                "sha256": (
                                    "7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                                    "5aa439"
                                ),
                                "size_bytes": 13,
                                "status": "missing",
                            },
                        ],
                    },
                ],
            },
        ],
        "duplicate listing": [
            "list_objects('sha256')",
            "raised RawDataError: Invalid or duplicate mirror listing metadata.",
        ],
        "negative listed size": [
            "list_objects('sha256')",
            "raised RawDataError: Invalid or duplicate mirror listing metadata.",
        ],
        "boolean listed size": [
            "list_objects('sha256')",
            "raised RawDataError: Invalid or duplicate mirror listing metadata.",
        ],
        "string listed size": [
            "list_objects('sha256')",
            "raised RawDataError: Invalid or duplicate mirror listing metadata.",
        ],
        "unreferenced only": [
            "list_objects('sha256')",
            {
                "schema_version": 1,
                "registry_commit": "0123456789abcdef0123456789abcdef01234567",
                "expected_manifest_sha256": (
                    "a263865c12a5d96fba55412b100a12a827f8f2378449c90db943c19dac6a7dfd"
                ),
                "expected_catalog_sha256": (
                    "6d0bcf5448daf3850c57ef2c6ba696949840462558c6dd5cd286c33d81e78c51"
                ),
                "verification_mode": "listing_size",
                "complete": False,
                "all_bytes_verified": False,
                "dataset_count": 3,
                "complete_dataset_count": 0,
                "file_count": 9,
                "unique_object_count": 8,
                "expected_unique_bytes": 1048671,
                "object_status_counts": {
                    "missing": 8,
                },
                "unreferenced_mirror_objects": 2,
                "objects": [
                    {
                        "key": (
                            "sha256/2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83de"
                            "83274"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/384edcf3b74a9c206660b35258921512377e2863c979952751540e3006b"
                            "d2329"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c5"
                            "aa439"
                        ),
                        "expected_bytes": 13,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1"
                            "db3ef"
                        ),
                        "expected_bytes": 24,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37c"
                            "fe609"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f8"
                            "340e2"
                        ),
                        "expected_bytes": 1048579,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/e04d324674643867606be416948587e1149d50fa111da6a110823fdcdef"
                            "ae22a"
                        ),
                        "expected_bytes": 14,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                    {
                        "key": (
                            "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b785"
                            "2b855"
                        ),
                        "expected_bytes": 0,
                        "listed_bytes": None,
                        "status": "missing",
                    },
                ],
                "datasets": [
                    {
                        "dataset_id": "first",
                        "files": 2,
                        "bytes": 38,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 2,
                        },
                        "inputs": [
                            {
                                "path": "datasets/first/raw/a.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/first/raw/b.csv",
                                "sha256": (
                                    "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc"
                                    "1db3ef"
                                ),
                                "size_bytes": 24,
                                "status": "missing",
                            },
                        ],
                    },
                    {
                        "dataset_id": "second",
                        "files": 3,
                        "bytes": 1048607,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 3,
                        },
                        "inputs": [
                            {
                                "path": "datasets/second/raw/a-copy.csv",
                                "sha256": (
                                    "d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37"
                                    "cfe609"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/second/raw/c.bin",
                                "sha256": (
                                    "dfc9339ad63a4fa659f7a3566b1d59f4604a724dc93042b2bc8121800f"
                                    "8340e2"
                                ),
                                "size_bytes": 1048579,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/second/raw/e.txt",
                                "sha256": (
                                    "2f7fecac7d2a46b446dea6ea59baa00e76811c2903057f6bdfe133e83d"
                                    "e83274"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                        ],
                    },
                    {
                        "dataset_id": "third",
                        "files": 4,
                        "bytes": 40,
                        "complete": False,
                        "all_bytes_verified": False,
                        "status_counts": {
                            "missing": 4,
                        },
                        "inputs": [
                            {
                                "path": "datasets/third/raw/d.txt",
                                "sha256": (
                                    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b78"
                                    "52b855"
                                ),
                                "size_bytes": 0,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/third/raw/f.txt",
                                "sha256": (
                                    "384edcf3b74a9c206660b35258921512377e2863c979952751540e3006"
                                    "bd2329"
                                ),
                                "size_bytes": 13,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/third/raw/g.txt",
                                "sha256": (
                                    "e04d324674643867606be416948587e1149d50fa111da6a110823fdcde"
                                    "fae22a"
                                ),
                                "size_bytes": 14,
                                "status": "missing",
                            },
                            {
                                "path": "datasets/third/raw/h.txt",
                                "sha256": (
                                    "7db6dffbb1462a37294aa3ef74140c0b0a397fbdb8f755efb825b60b1c"
                                    "5aa439"
                                ),
                                "size_bytes": 13,
                                "status": "missing",
                            },
                        ],
                    },
                ],
            },
        ],
    },
    "raw-inventory command": {
        "complete": {
            "calls": [
                (
                    "open_registry_mirror(None, None, ['DPL_MIRROR_ACCESS_KEY_ID', "
                    "'DPL_MIRROR_BUCKET', 'DPL_MIRROR_ENDPOINT', "
                    "'DPL_MIRROR_SECRET_ACCESS_KEY'], {'root': None})"
                ),
                "list_objects('sha256')",
            ],
            "exit": None,
            "stdout": (
                '{"all_bytes_verified": false, "complete": true, "complete_dataset_count": 2, '
                '"dataset_count": 2, "datasets": [{"all_bytes_verified": false, "bytes": 14, '
                '"complete": true, "dataset_id": "first", "files": 1, "inputs": [{"path": '
                '"datasets/first/raw/a.csv", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}, {"all_bytes_verified": false, "bytes": 24, "complete": '
                'true, "dataset_id": "second", "files": 1, "inputs": [{"path": '
                '"datasets/second/raw/b.csv", "sha256": '
                '"d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}], "expected_catalog_sha256": '
                '"27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf", '
                '"expected_manifest_sha256": '
                '"c7721c628f194864cfe31df8f9f12029e39a99afc8e5c524f61055fe00bec76a", '
                '"expected_unique_bytes": 38, "file_count": 2, "object_status_counts": '
                '{"size_matched": 2}, "objects": [{"expected_bytes": 24, "key": '
                '"sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"listed_bytes": 24, "status": "size_matched"}, {"expected_bytes": 14, "key": '
                '"sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"listed_bytes": 14, "status": "size_matched"}], "registry_commit": '
                '"0123456789abcdef0123456789abcdef01234567", "schema_version": 1, '
                '"unique_object_count": 2, "unreferenced_mirror_objects": 0, '
                '"verification_mode": "listing_size"}\n'
            ),
            "stderr": "",
        },
        "complete, bytes verified": {
            "calls": [
                (
                    "open_registry_mirror(None, None, ['DPL_MIRROR_ACCESS_KEY_ID', "
                    "'DPL_MIRROR_BUCKET', 'DPL_MIRROR_ENDPOINT', "
                    "'DPL_MIRROR_SECRET_ACCESS_KEY'], {'root': None})"
                ),
                "list_objects('sha256')",
                (
                    "open_reader('sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497"
                    "e1dc1db3ef')"
                ),
                (
                    "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda8"
                    "3f37cfe609')"
                ),
            ],
            "exit": None,
            "stdout": (
                '{"all_bytes_verified": true, "complete": true, "complete_dataset_count": 2, '
                '"dataset_count": 2, "datasets": [{"all_bytes_verified": true, "bytes": 14, '
                '"complete": true, "dataset_id": "first", "files": 1, "inputs": [{"path": '
                '"datasets/first/raw/a.csv", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "status": "verified"}], "status_counts": {"verified": 1}}, '
                '{"all_bytes_verified": true, "bytes": 24, "complete": true, "dataset_id": '
                '"second", "files": 1, "inputs": [{"path": "datasets/second/raw/b.csv", '
                '"sha256": "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "status": "verified"}], "status_counts": {"verified": 1}}], '
                '"expected_catalog_sha256": "27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a3'
                '1373e1ac5f2fdf", "expected_manifest_sha256": '
                '"c7721c628f194864cfe31df8f9f12029e39a99afc8e5c524f61055fe00bec76a", '
                '"expected_unique_bytes": 38, "file_count": 2, "object_status_counts": '
                '{"verified": 2}, "objects": [{"expected_bytes": 24, "key": '
                '"sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"listed_bytes": 24, "status": "verified"}, {"expected_bytes": 14, "key": '
                '"sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"listed_bytes": 14, "status": "verified"}], "registry_commit": '
                '"0123456789abcdef0123456789abcdef01234567", "schema_version": 1, '
                '"unique_object_count": 2, "unreferenced_mirror_objects": 0, '
                '"verification_mode": "sha256"}\n'
            ),
            "stderr": "",
        },
        "complete, through the mirror settings": {
            "calls": [
                OPENS_THE_MIRROR,
                "list_objects('sha256')",
            ],
            "exit": None,
            "stdout": (
                '{"all_bytes_verified": false, "complete": true, "complete_dataset_count": 2, '
                '"dataset_count": 2, "datasets": [{"all_bytes_verified": false, "bytes": 14, '
                '"complete": true, "dataset_id": "first", "files": 1, "inputs": [{"path": '
                '"datasets/first/raw/a.csv", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}, {"all_bytes_verified": false, "bytes": 24, "complete": '
                'true, "dataset_id": "second", "files": 1, "inputs": [{"path": '
                '"datasets/second/raw/b.csv", "sha256": '
                '"d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}], "expected_catalog_sha256": '
                '"27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf", '
                '"expected_manifest_sha256": '
                '"c7721c628f194864cfe31df8f9f12029e39a99afc8e5c524f61055fe00bec76a", '
                '"expected_unique_bytes": 38, "file_count": 2, "object_status_counts": '
                '{"size_matched": 2}, "objects": [{"expected_bytes": 24, "key": '
                '"sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"listed_bytes": 24, "status": "size_matched"}, {"expected_bytes": 14, "key": '
                '"sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"listed_bytes": 14, "status": "size_matched"}], "registry_commit": '
                '"0123456789abcdef0123456789abcdef01234567", "schema_version": 1, '
                '"unique_object_count": 2, "unreferenced_mirror_objects": 0, '
                '"verification_mode": "listing_size"}\n'
            ),
            "stderr": "",
        },
        "explicit location": {
            "calls": [
                (
                    "open_registry_mirror('example-other', "
                    "'https://fedcba9876543210fedcba9876543210.eu.r2.cloudflarestorage.com', "
                    "[], {'root': None})"
                ),
                "list_objects('sha256')",
            ],
            "exit": None,
            "stdout": (
                '{"all_bytes_verified": false, "complete": true, "complete_dataset_count": 2, '
                '"dataset_count": 2, "datasets": [{"all_bytes_verified": false, "bytes": 14, '
                '"complete": true, "dataset_id": "first", "files": 1, "inputs": [{"path": '
                '"datasets/first/raw/a.csv", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}, {"all_bytes_verified": false, "bytes": 24, "complete": '
                'true, "dataset_id": "second", "files": 1, "inputs": [{"path": '
                '"datasets/second/raw/b.csv", "sha256": '
                '"d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}], "expected_catalog_sha256": '
                '"27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf", '
                '"expected_manifest_sha256": '
                '"c7721c628f194864cfe31df8f9f12029e39a99afc8e5c524f61055fe00bec76a", '
                '"expected_unique_bytes": 38, "file_count": 2, "object_status_counts": '
                '{"size_matched": 2}, "objects": [{"expected_bytes": 24, "key": '
                '"sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"listed_bytes": 24, "status": "size_matched"}, {"expected_bytes": 14, "key": '
                '"sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"listed_bytes": 14, "status": "size_matched"}], "registry_commit": '
                '"0123456789abcdef0123456789abcdef01234567", "schema_version": 1, '
                '"unique_object_count": 2, "unreferenced_mirror_objects": 0, '
                '"verification_mode": "listing_size"}\n'
            ),
            "stderr": "",
        },
        "incomplete": {
            "calls": [
                (
                    "open_registry_mirror(None, None, ['DPL_MIRROR_ACCESS_KEY_ID', "
                    "'DPL_MIRROR_BUCKET', 'DPL_MIRROR_ENDPOINT', "
                    "'DPL_MIRROR_SECRET_ACCESS_KEY'], {'root': None})"
                ),
                "list_objects('sha256')",
            ],
            "exit": 2,
            "stdout": (
                '{"all_bytes_verified": false, "complete": false, "complete_dataset_count": 1, '
                '"dataset_count": 2, "datasets": [{"all_bytes_verified": false, "bytes": 14, '
                '"complete": true, "dataset_id": "first", "files": 1, "inputs": [{"path": '
                '"datasets/first/raw/a.csv", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}, {"all_bytes_verified": false, "bytes": 24, "complete": '
                'false, "dataset_id": "second", "files": 1, "inputs": [{"path": '
                '"datasets/second/raw/b.csv", "sha256": '
                '"d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "status": "missing"}], "status_counts": {"missing": 1}}], '
                '"expected_catalog_sha256": "27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a3'
                '1373e1ac5f2fdf", "expected_manifest_sha256": '
                '"c7721c628f194864cfe31df8f9f12029e39a99afc8e5c524f61055fe00bec76a", '
                '"expected_unique_bytes": 38, "file_count": 2, "object_status_counts": '
                '{"missing": 1, "size_matched": 1}, "objects": [{"expected_bytes": 24, "key": '
                '"sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"listed_bytes": null, "status": "missing"}, {"expected_bytes": 14, "key": '
                '"sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"listed_bytes": 14, "status": "size_matched"}], "registry_commit": '
                '"0123456789abcdef0123456789abcdef01234567", "schema_version": 1, '
                '"unique_object_count": 2, "unreferenced_mirror_objects": 0, '
                '"verification_mode": "listing_size"}\n'
            ),
            "stderr": "Registry mirror coverage is incomplete; inspect the JSON report.\n",
        },
        "corrupt, listing only": {
            "calls": [
                (
                    "open_registry_mirror(None, None, ['DPL_MIRROR_ACCESS_KEY_ID', "
                    "'DPL_MIRROR_BUCKET', 'DPL_MIRROR_ENDPOINT', "
                    "'DPL_MIRROR_SECRET_ACCESS_KEY'], {'root': None})"
                ),
                "list_objects('sha256')",
            ],
            "exit": 2,
            "stdout": (
                '{"all_bytes_verified": false, "complete": false, "complete_dataset_count": 1, '
                '"dataset_count": 2, "datasets": [{"all_bytes_verified": false, "bytes": 14, '
                '"complete": true, "dataset_id": "first", "files": 1, "inputs": [{"path": '
                '"datasets/first/raw/a.csv", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "status": "size_matched"}], "status_counts": '
                '{"size_matched": 1}}, {"all_bytes_verified": false, "bytes": 24, "complete": '
                'false, "dataset_id": "second", "files": 1, "inputs": [{"path": '
                '"datasets/second/raw/b.csv", "sha256": '
                '"d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "status": "size_mismatch"}], "status_counts": '
                '{"size_mismatch": 1}}], "expected_catalog_sha256": '
                '"27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf", '
                '"expected_manifest_sha256": '
                '"c7721c628f194864cfe31df8f9f12029e39a99afc8e5c524f61055fe00bec76a", '
                '"expected_unique_bytes": 38, "file_count": 2, "object_status_counts": '
                '{"size_matched": 1, "size_mismatch": 1}, "objects": [{"expected_bytes": 24, '
                '"key": "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3e'
                'f", "listed_bytes": 25, "status": "size_mismatch"}, {"expected_bytes": 14, '
                '"key": "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe60'
                '9", "listed_bytes": 14, "status": "size_matched"}], "registry_commit": '
                '"0123456789abcdef0123456789abcdef01234567", "schema_version": 1, '
                '"unique_object_count": 2, "unreferenced_mirror_objects": 0, '
                '"verification_mode": "listing_size"}\n'
            ),
            "stderr": "Registry mirror coverage is incomplete; inspect the JSON report.\n",
        },
        "corrupt, bytes verified": {
            "calls": [
                (
                    "open_registry_mirror(None, None, ['DPL_MIRROR_ACCESS_KEY_ID', "
                    "'DPL_MIRROR_BUCKET', 'DPL_MIRROR_ENDPOINT', "
                    "'DPL_MIRROR_SECRET_ACCESS_KEY'], {'root': None})"
                ),
                "list_objects('sha256')",
                (
                    "open_reader('sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda8"
                    "3f37cfe609')"
                ),
            ],
            "exit": 2,
            "stdout": (
                '{"all_bytes_verified": false, "complete": false, "complete_dataset_count": 1, '
                '"dataset_count": 2, "datasets": [{"all_bytes_verified": true, "bytes": 14, '
                '"complete": true, "dataset_id": "first", "files": 1, "inputs": [{"path": '
                '"datasets/first/raw/a.csv", "sha256": '
                '"d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe609", '
                '"size_bytes": 14, "status": "verified"}], "status_counts": {"verified": 1}}, '
                '{"all_bytes_verified": false, "bytes": 24, "complete": false, "dataset_id": '
                '"second", "files": 1, "inputs": [{"path": "datasets/second/raw/b.csv", '
                '"sha256": "d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3ef", '
                '"size_bytes": 24, "status": "size_mismatch"}], "status_counts": '
                '{"size_mismatch": 1}}], "expected_catalog_sha256": '
                '"27462d6c76f5814c09e06739779554da4df0c6ec2fe7e7b6a31373e1ac5f2fdf", '
                '"expected_manifest_sha256": '
                '"c7721c628f194864cfe31df8f9f12029e39a99afc8e5c524f61055fe00bec76a", '
                '"expected_unique_bytes": 38, "file_count": 2, "object_status_counts": '
                '{"size_mismatch": 1, "verified": 1}, "objects": [{"expected_bytes": 24, '
                '"key": "sha256/d23617887e5a0f0fb194afc05f5ab642cc05c6cdd9641c4c032497e1dc1db3e'
                'f", "listed_bytes": 25, "status": "size_mismatch"}, {"expected_bytes": 14, '
                '"key": "sha256/d70ab830933d8c90b1567e61bc6db107c1f66be98a14aab48dfda83f37cfe60'
                '9", "listed_bytes": 14, "status": "verified"}], "registry_commit": '
                '"0123456789abcdef0123456789abcdef01234567", "schema_version": 1, '
                '"unique_object_count": 2, "unreferenced_mirror_objects": 0, '
                '"verification_mode": "sha256"}\n'
            ),
            "stderr": "Registry mirror coverage is incomplete; inspect the JSON report.\n",
        },
        "another commit": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Inventory audit failed; check pinned inputs and private mirror access.\n",
        },
        "invalid commit": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Inventory audit failed; check pinned inputs and private mirror access.\n",
        },
        "missing manifest": {
            "calls": [],
            "exit": 1,
            "stdout": "",
            "stderr": "Inventory audit failed; check pinned inputs and private mirror access.\n",
        },
        "listing failure": {
            "calls": [
                (
                    "open_registry_mirror(None, None, ['DPL_MIRROR_ACCESS_KEY_ID', "
                    "'DPL_MIRROR_BUCKET', 'DPL_MIRROR_ENDPOINT', "
                    "'DPL_MIRROR_SECRET_ACCESS_KEY'], {'root': None})"
                ),
                "list_objects('sha256')",
            ],
            "exit": 1,
            "stdout": "",
            "stderr": "Inventory audit failed; check pinned inputs and private mirror access.\n",
        },
        "no mirror settings": {
            "calls": [],
            "exit": 3,
            "stdout": "",
            "stderr": (
                "Object storage role raw-mirror-read is not usable.; missing: "
                "DPL_MIRROR_BUCKET, DPL_MIRROR_ENDPOINT, DPL_MIRROR_ACCESS_KEY_ID, "
                "DPL_MIRROR_SECRET_ACCESS_KEY\n"
            ),
        },
        "half a key pair": {
            "calls": [],
            "exit": 3,
            "stdout": "",
            "stderr": (
                "Object storage role raw-mirror-read is not usable.; missing: "
                "DPL_MIRROR_ACCESS_KEY_ID\n"
            ),
        },
        "no arguments": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_INVENTORY_USAGE
            + (
                "data-platform-lab raw-inventory: error: the following arguments are required: "
                "--manifest, --catalog, --commit\n"
            ),
        },
        "no commit": {
            "calls": [],
            "exit": 2,
            "stdout": "",
            "stderr": RAW_INVENTORY_USAGE
            + (
                "data-platform-lab raw-inventory: error: the following arguments are required: "
                "--commit\n"
            ),
        },
        "help": {
            "calls": [],
            "exit": 0,
            "stdout": RAW_INVENTORY_USAGE
            + (
                "\n"
                "options:\n"
                "  -h, --help            show this help message and exit\n"
                "  --manifest MANIFEST\n"
                "  --catalog CATALOG\n"
                "  --commit COMMIT\n"
                "  --r2-bucket R2_BUCKET\n"
                "  --r2-endpoint R2_ENDPOINT\n"
                "  --verify-bytes\n"
            ),
            "stderr": "",
        },
    },
}


SCENARIOS = scenarios(raw_mirror, raw_extensions, raw_cli, raw_inventory, raw_inventory_cli)
CASES = [(group, case) for group, cases in FROZEN.items() for case in cases]


@cache
def _run(group: str) -> Any:
    return as_json(SCENARIOS[group]())


@pytest.mark.parametrize(("group", "case"), CASES)
def test_outcomes_are_frozen(group: str, case: str) -> None:
    observed = _run(group)[case]
    assert observed == FROZEN[group][case]
    # Equal dictionaries may differ in order; their JSON does not, and the reports keep it.
    assert json.dumps(observed) == json.dumps(FROZEN[group][case])


@pytest.mark.parametrize("group", list(FROZEN))
def test_every_case_is_frozen_in_order(group: str) -> None:
    assert list(_run(group)) == list(FROZEN[group])


def test_every_scenario_group_is_frozen() -> None:
    assert list(SCENARIOS) == list(FROZEN)


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
