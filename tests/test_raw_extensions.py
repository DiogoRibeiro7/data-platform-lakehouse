"""The raw mirror's extension point, its place below the archive, and its script entry points."""

from __future__ import annotations

import ast
import hashlib
import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from data_platform_core.config.extensions import ExtensionPoint, RegistryError

import data_platform_lakehouse
from data_platform_lakehouse.raw import extensions
from data_platform_lakehouse.raw.mirror import RawResolver

_PACKAGE = Path(data_platform_lakehouse.__file__ or "").parent
_RAW = sorted((_PACKAGE / "raw").glob("*.py"))
_SANITISED = "Raw resolution failed; check the trusted pin, cache and mirror access.\n"
_MODULES = ("mirror", "extensions", "cli", "inventory", "inventory_cli")
"""The modules of the raw mirror (Bronze)."""


def _imports(path: Path) -> set[str]:
    """Every absolute import in a module, including imports inside functions."""
    names: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.add(node.module)
            names.update(f"{node.module}.{alias.name}" for alias in node.names)
    return names


def _run(*arguments: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    """Run Python in a fresh process that imports this source tree."""
    path = os.pathsep.join(filter(None, (str(_PACKAGE.parent), os.environ.get("PYTHONPATH"))))
    return subprocess.run(
        [sys.executable, *arguments],
        capture_output=True,
        text=True,
        cwd=cwd,
        env={**os.environ, "PYTHONPATH": path},
        check=False,
    )


def _resolver(
    resolver: RawResolver, contracts: tuple[Path, ...], workspace: Path
) -> dict[str, object]:
    return {"contracts": len(contracts)}


@pytest.fixture
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give one test an empty contract-resolver registry without loaders."""
    monkeypatch.setattr(extensions, "CONTRACT_RESOLVERS", ExtensionPoint("test resolvers"))
    monkeypatch.setattr(extensions, "_resolvers", [])


def test_the_raw_package_holds_the_raw_mirror_modules() -> None:
    assert sorted(path.stem for path in _RAW) == sorted(("__init__", *_MODULES))


@pytest.mark.parametrize("path", _RAW, ids=lambda path: path.stem)
def test_the_raw_mirror_imports_no_other_part_of_the_lakehouse(path: Path) -> None:
    """Bronze is the bottom layer: the archive and curation build on it, never the reverse."""
    own = f"{data_platform_lakehouse.__name__}."
    assert {
        name for name in _imports(path) if name.startswith(own) and not name.startswith(f"{own}raw")
    } == set()


@pytest.mark.usefixtures("isolated")
def test_a_contract_resolver_registers_once_and_never_replaces_another() -> None:
    extensions.register_contract_resolver(_resolver)
    extensions.register_contract_resolver(_resolver)
    with pytest.raises(RegistryError, match="already registered"):
        extensions.register_contract_resolver(lambda resolver, paths, workspace: {})
    assert extensions.contract_resolver() is _resolver


@pytest.mark.usefixtures("isolated")
def test_without_a_resolver_the_lookup_fails_loudly() -> None:
    with pytest.raises(RegistryError, match="No raw contract resolver is registered"):
        extensions.contract_resolver()


@pytest.mark.usefixtures("isolated")
def test_the_lookup_runs_each_loader_until_it_first_succeeds() -> None:
    calls: list[int] = []

    def loader() -> None:
        calls.append(len(calls))
        if len(calls) == 1:
            raise OSError("transient")
        extensions.register_contract_resolver(_resolver)

    extensions.CONTRACT_RESOLVERS.add_loader(loader)
    with pytest.raises(OSError, match="transient"):
        extensions.contract_resolver()
    assert extensions.contract_resolver() is _resolver
    assert extensions.contract_resolver() is _resolver
    assert calls == [0, 1]


def test_the_lakehouse_registers_no_contract_resolver(tmp_path: Path) -> None:
    """A contract format belongs to a higher layer: alone, ``--contract`` is a wiring error."""
    raw = _run(
        "-m",
        "data_platform_lakehouse.raw.cli",
        "--contract",
        str(tmp_path / "missing.json"),
        "--workspace",
        str(tmp_path),
        "--cache-root",
        str(tmp_path / "cache"),
        cwd=tmp_path,
    )
    assert raw.returncode == 1
    assert raw.stderr.endswith("RegistryError: No raw contract resolver is registered.\n")
    assert not (tmp_path / "cache").exists()


def test_the_raw_data_script_uses_the_registered_resolver(tmp_path: Path) -> None:
    """Run as a script, the command uses the registrations of the importable module."""
    code = textwrap.dedent(
        """
        import runpy, sys
        from pathlib import Path
        from data_platform_lakehouse.raw import extensions

        def resolve(resolver, contracts, workspace):
            contracts[0].read_bytes()  # the contract is missing
            return {}

        extensions.register_contract_resolver(resolve)
        sys.argv[1:] = ["--contract", "missing.json", "--workspace", ".", "--cache-root", "cache"]
        runpy.run_module("data_platform_lakehouse.raw.cli", run_name="__main__", alter_sys=True)
        """
    )
    raw = _run("-c", code, cwd=tmp_path)
    assert raw.returncode == 1
    assert raw.stderr == _SANITISED


def test_the_raw_data_script_resolves_offline(tmp_path: Path) -> None:
    digest = hashlib.sha256(b"data").hexdigest()
    arguments = ("--sha256", digest, "--size-bytes", "4", "--cache-root", "cache")
    miss = _run("-m", "data_platform_lakehouse.raw.cli", *arguments, cwd=tmp_path)
    assert miss.returncode == 1
    assert miss.stderr == _SANITISED
    entry = tmp_path / "cache" / "sha256" / digest
    entry.parent.mkdir(parents=True)
    entry.write_bytes(b"data")
    hit = _run("-m", "data_platform_lakehouse.raw.cli", *arguments, cwd=tmp_path)
    assert hit.returncode == 0, hit.stderr
    assert json.loads(hit.stdout) == {
        "mirror_key": f"sha256/{digest}",
        "path": str(entry.resolve()),
        "sha256": digest,
        "size_bytes": 4,
        "transport": "cache",
    }


def test_the_raw_inventory_script_fails_closed(tmp_path: Path) -> None:
    arguments = ("--manifest", "manifest.json", "--catalog", "catalog.json", "--commit", "HEAD")
    audit = _run("-m", "data_platform_lakehouse.raw.inventory_cli", *arguments, cwd=tmp_path)
    assert audit.returncode == 1
    assert audit.stderr == (
        "Inventory audit failed; check pinned inputs and private mirror access.\n"
    )
