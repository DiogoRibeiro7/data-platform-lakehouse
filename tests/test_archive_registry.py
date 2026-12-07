"""Extension points through which higher layers extend the generic research archive."""

from __future__ import annotations

import argparse
import ast
import json
import os
import subprocess
import sys
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from data_platform_core.config.extensions import ExtensionPoint, RegistryError

import data_platform_lakehouse
from data_platform_lakehouse.archive import catalogue, cli, models_v1, registry
from data_platform_lakehouse.archive.catalogue import (
    Candidate,
    DataCatalog,
    canonical,
    parse_manifest,
    sha256,
)
from data_platform_lakehouse.archive.generic import parse_generic_manifest
from data_platform_lakehouse.archive.models_v1 import DEFINITIONS, unit
from data_platform_lakehouse.archive.registry import Definition

_PACKAGE = Path(data_platform_lakehouse.__file__ or "").parent
_EXAMPLE = Definition(
    "example.table", "silver", "Example", (("id", "BIGINT"),), ("id",), None, None, ("example",)
)
# Lower layers must not reach the modules registered into them, not even lazily, and the frozen
# v1 table must not be built from curation code.
_FORBIDDEN = {
    "archive/registry.py": {
        "data_platform_lakehouse.archive",
        "data_platform_lakehouse.curation",
        "data_platform_lakehouse.raw",
    },
    "archive/catalogue.py": {
        "data_platform_lakehouse.archive.models_v1",
        "data_platform_lakehouse.archive.generic",
    },
    "archive/generic.py": {"data_platform_lakehouse.archive.models_v1"},
    "archive/cli.py": {"data_platform_lakehouse.archive.models_v1"},
    "archive/models_v1.py": {
        "data_platform_lakehouse.archive.catalogue",
        "data_platform_lakehouse.curation",
        "data_platform_lakehouse.raw",
    },
}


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


def _run(*arguments: str) -> subprocess.CompletedProcess[str]:
    """Run Python in a fresh process that imports this source tree."""
    path = os.pathsep.join(filter(None, (str(_PACKAGE.parent), os.environ.get("PYTHONPATH"))))
    return subprocess.run(
        [sys.executable, *arguments],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": path},
        check=False,
    )


@pytest.fixture
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give one test an empty definitions registry without loaders."""
    monkeypatch.setattr(registry, "MODELS", ExtensionPoint("test models"))
    monkeypatch.setattr(registry, "_definitions", {})
    monkeypatch.setattr(registry, "_units", {})


@pytest.mark.parametrize("module", sorted(_FORBIDDEN))
def test_archive_modules_do_not_import_their_extensions(module: str) -> None:
    imported = _imports(_PACKAGE / module)
    assert not {
        name
        for name in imported
        for forbidden in _FORBIDDEN[module]
        if name == forbidden or name.startswith(forbidden + ".")
    }


def test_first_lookup_registers_what_importing_the_catalogue_used_to() -> None:
    code = """
import sys
from data_platform_lakehouse.archive.catalogue import (
    DatasetPin, ResearchDataError, canonical, parse_manifest, sha256
)
assert "data_platform_lakehouse.archive.models_v1" not in sys.modules
try:
    DatasetPin("gdp-resilience.unknown", "a" * 64, "a" * 64).validate()
except ResearchDataError as error:
    print(error)
assert "data_platform_lakehouse.archive.models_v1" in sys.modules
raw = canonical({"schema_version": 2})
try:
    parse_manifest(raw, sha256(raw))
except ResearchDataError as error:
    print(error)
"""
    result = _run("-c", code)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [
        "Unknown static analytical dataset.",
        "Invalid generic catalogue envelope.",
    ]


def test_script_entry_points_use_the_registered_operations(tmp_path: Path) -> None:
    # The lab's script run prints its registered ``models`` report. This package registers no
    # operation, so a loader registers one here, on the importable module, before the run.
    code = """
import runpy, sys
from data_platform_lakehouse.archive import cli, registry
registry.COMMANDS.add_loader(lambda: cli.register_report("models", lambda: {"models": []}))
sys.argv = ["research-data", "models"]
runpy.run_module("data_platform_lakehouse.archive.cli", run_name="__main__", alter_sys=True)
"""
    models = _run("-c", code)
    assert models.returncode == 0, models.stderr
    assert json.loads(models.stdout) == {"models": []}
    archive = tmp_path / "archive"
    archive.mkdir()
    arguments = ("list", "--backend", "local", "--archive-root", str(archive))
    cache = ("--cache-root", str(tmp_path / "cache"))
    listed = _run("-m", "data_platform_lakehouse.archive.cli", *arguments, *cache)
    assert listed.returncode == 0, listed.stderr
    assert listed.stdout == '{"datasets":[]}\n'


def test_registered_definitions_are_the_installed_models() -> None:
    assert dict(registry.definitions()) == DEFINITIONS
    entry = DEFINITIONS["ons-pay.observations"]
    assert registry.columns(entry)[-1] == {
        "name": "registry_commit",
        "type": "VARCHAR",
        "unit": None,
    }
    assert registry.columns(entry)[4] == {
        "name": "pay_year",
        "type": "INTEGER",
        "unit": "calendar_year",
    }
    registry.register_definitions(DEFINITIONS.values(), unit=unit)
    with pytest.raises(RegistryError, match="Conflicting"):
        registry.register_definitions([replace(entry, description="changed")], unit=unit)
    with pytest.raises(RegistryError, match="Conflicting"):
        registry.register_definitions([entry], unit=lambda name: None)
    with pytest.raises(RegistryError, match="Conflicting"):
        registry.register_definitions([_EXAMPLE, replace(_EXAMPLE, layer="gold")], unit=unit)
    assert "example.table" not in registry.definitions()
    assert registry.definitions()["ons-pay.observations"] is entry


@pytest.mark.usefixtures("isolated")
def test_an_empty_definitions_registry_fails_loudly() -> None:
    with pytest.raises(RegistryError, match="No analytical model definitions"):
        registry.definitions()


@pytest.mark.usefixtures("isolated")
def test_a_loader_runs_until_it_first_succeeds() -> None:
    calls: list[int] = []

    def loader() -> None:
        calls.append(len(calls))
        if len(calls) == 1:
            raise OSError("transient")
        registry.register_definitions([_EXAMPLE], unit=lambda name: "count")
        # A lookup made by the running loader does not run it again.
        assert dict(registry.definitions()) == {"example.table": _EXAMPLE}

    registry.MODELS.add_loader(loader)
    with pytest.raises(OSError, match="transient"):
        registry.definitions()
    assert dict(registry.definitions()) == {"example.table": _EXAMPLE}
    assert dict(registry.definitions()) == {"example.table": _EXAMPLE}
    assert calls == [0, 1]
    assert registry.columns(_EXAMPLE) == [{"name": "id", "type": "BIGINT", "unit": "count"}]
    unregistered = replace(_EXAMPLE, dataset_id="other.table")
    assert registry.columns(unregistered) == [{"name": "id", "type": "BIGINT", "unit": None}]


def test_manifest_parsers_dispatch_by_schema_version(monkeypatch: pytest.MonkeyPatch) -> None:
    catalogue.register_manifest_parser(2, parse_generic_manifest)
    with pytest.raises(RegistryError, match="Conflicting parser"):
        catalogue.register_manifest_parser(2, lambda value, identity: ())
    for version in (1, True):
        with pytest.raises(ValueError, match="other than 1"):
            catalogue.register_manifest_parser(version, parse_generic_manifest)
    monkeypatch.setattr(catalogue, "_MANIFEST_PARSERS", dict(catalogue._MANIFEST_PARSERS))
    seen: list[tuple[dict[str, object], str]] = []

    def parser(value: dict[str, object], identity: str) -> tuple[catalogue.TableEntry, ...]:
        seen.append((value, identity))
        return ()

    catalogue.register_manifest_parser(7, parser)
    raw = canonical({"schema_version": 7})
    assert parse_manifest(raw, sha256(raw)) == ()
    assert seen == [({"schema_version": 7}, sha256(raw))]


def test_the_archive_package_registers_the_frozen_definitions_on_first_lookup() -> None:
    code = """
import sys
import data_platform_lakehouse.archive
from data_platform_lakehouse.archive import registry
assert "data_platform_lakehouse.archive.models_v1" not in sys.modules
definitions = registry.definitions()
from data_platform_lakehouse.archive import models_v1
assert dict(definitions) == models_v1.DEFINITIONS
assert all(definitions[key] is item for key, item in models_v1.DEFINITIONS.items())
print(len(definitions))
"""
    result = _run("-c", code)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["13"]


def test_registering_the_same_definitions_again_is_a_no_op() -> None:
    """A composition root, such as the lab's, may register the same objects with the same units."""
    before = dict(registry.definitions())
    models_v1.register()
    registry.register_definitions(DEFINITIONS.values(), unit=unit)
    assert all(registry.definitions()[key] is item for key, item in DEFINITIONS.items())
    try:
        # Equal copies are accepted as well; they replace the stored objects with equal ones.
        registry.register_definitions([replace(item) for item in DEFINITIONS.values()], unit=unit)
        assert dict(registry.definitions()) == before
    finally:
        models_v1.register()
    assert all(registry.definitions()[key] is item for key, item in DEFINITIONS.items())


def test_the_frozen_table_holds_the_v1_models() -> None:
    assert len(DEFINITIONS) == 13
    assert all(key == item.dataset_id for key, item in DEFINITIONS.items())
    assert {key.split(".")[0] for key in DEFINITIONS} == {"gdp-resilience", "ons-pay"}
    assert models_v1.Definition is Definition


@pytest.fixture
def operations(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give one test empty research-data operation tables without loaders."""
    monkeypatch.setattr(registry, "COMMANDS", ExtensionPoint("test operations"))
    monkeypatch.setattr(cli, "_REPORTS", {})
    monkeypatch.setattr(cli, "_ARCHIVE_SOURCES", {})
    monkeypatch.setattr(cli, "_CATALOG_QUERIES", {})


def _models() -> dict[str, object]:
    return {"models": []}


def _archive_source(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> tuple[dict[str, Any], tuple[Candidate, ...]]:
    return {}, ()


def _query(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> Callable[[DataCatalog], dict[str, object]]:
    return lambda catalog: {}


@pytest.mark.usefixtures("operations")
def test_research_cli_lists_registered_operations_in_order(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The lab registers these operations (domain adapters and article contracts) itself.
    cli.register_report("models", _models)
    cli.register_archive_source("archive-gdp", _archive_source)
    cli.register_archive_source("archive-ons", _archive_source)
    cli.register_catalog_query("resolve", _query)
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["--help"])
    assert exit_info.value.code == 0
    assert (
        "{models,list,search,archive-gdp,archive-ons,archive-generic,load,resolve}"
        in capsys.readouterr().out
    )


@pytest.mark.usefixtures("operations")
def test_cli_operations_register_once_and_never_replace_another() -> None:
    cli.register_report("models", _models)
    cli.register_archive_source("archive-gdp", _archive_source)
    cli.register_catalog_query("resolve", _query)
    cli.register_report("models", _models)
    with pytest.raises(RegistryError, match="already defined"):
        cli.register_report("list", _models)
    with pytest.raises(RegistryError, match="already defined"):
        cli.register_catalog_query("models", _query)
    with pytest.raises(RegistryError, match="already registered"):
        cli.register_archive_source("archive-gdp", lambda parser, args: ({}, ()))
