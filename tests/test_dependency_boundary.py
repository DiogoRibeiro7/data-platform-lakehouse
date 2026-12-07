"""The lakehouse imports the standard library, core, connectors, DataExcept and its drivers.

Every module under ``src/data_platform_lakehouse`` is parsed, not imported, so an import inside
a function, under ``TYPE_CHECKING``, behind ``try`` or through ``importlib`` is checked as well.
Each driver (DuckDB, pyarrow, PyIceberg) is allowed only in the modules of its optional extra,
and every other third-party package is refused, as is any package added later without changing
this test; boto3 is reached through connectors only. The higher platform packages (access,
pipelines), the lab and the private deployment repository are therefore refused, and so are
relative imports: the lab's compatibility shims require every import here to be absolute.
Package ``__init__`` modules import nothing, so importing a subpackage never loads a driver.

The maps below have one section per planned pull request, so that parallel pull requests each
edit their own lines only.
"""

from __future__ import annotations

import ast
import sys
import tomllib
from pathlib import Path

import pytest

PACKAGE = "data_platform_lakehouse"
REPOSITORY = Path(__file__).resolve().parents[1]
SOURCE_ROOT = REPOSITORY / "src" / PACKAGE
SKELETON = (
    PACKAGE,
    f"{PACKAGE}.raw",
    f"{PACKAGE}.archive",
    f"{PACKAGE}.curation",
    f"{PACKAGE}.iceberg",
    f"{PACKAGE}.parquet",
)
"""The packages of the scaffold; each pull request's own tests name the modules it adds."""
ALLOWED = frozenset({PACKAGE, "data_platform_core", "data_platform_connectors", "dataexcept"})
"""Top-level packages every module may import, besides the standard library."""
OPTIONAL_IMPORTS: dict[str, frozenset[str]] = {
    # Keyed by module, not by driver as in data-platform-connectors, so that each planned pull
    # request adds its modules in its own section and none edits another's line. The entries
    # follow the lab's code at the source commit (paths relative to the lab's package).
    #
    # L1 raw mirror (Bronze): no driver; S3 is reached through connectors.
    #
    # L2 archive core: no driver.
    #
    # L3 Silver curation: DuckDB curates and writes the Silver Parquet (curation/generic.py:595).
    f"{PACKAGE}.curation.generic": frozenset({"duckdb"}),
    #
    # L4 generic v2 archive: DuckDB re-reads the Silver tables (research/generic_archive.py:409).
    f"{PACKAGE}.archive.generic": frozenset({"duckdb"}),
    #
    # L5 partitioned v3 archive: DuckDB writes the partition shards (research/partitioned.py:384).
    f"{PACKAGE}.archive.partitioned": frozenset({"duckdb"}),
    #
    # L6 Iceberg: PyIceberg builds the SQL catalogue (iceberg/catalog.py:35).
    f"{PACKAGE}.iceberg.catalog": frozenset({"pyiceberg"}),
    #
    # L7 export and pinned source: pyarrow writes and re-reads the export
    # (analytical/export.py:63). archive.source imports no driver: connectors' Parquet reader
    # imports pyarrow when a table is read (publishing/source.py:17).
    f"{PACKAGE}.parquet.export": frozenset({"pyarrow"}),
}
"""Third-party top-level packages each named module may import, as an optional extra."""
EXTRAS = {"duckdb": "duckdb", "pyarrow": "pyarrow", "pyiceberg": "iceberg"}
"""The extra in ``pyproject.toml`` that installs each driver (the distribution has its name)."""
INIT_IMPORTS: frozenset[tuple[str, str]] = frozenset(
    (
        # (package, module) pairs: the ``__init__`` of the package may import the module, named
        # as the scan records it (``x`` for ``from x import y``). Only the archive package is
        # planned to have any: it adds the extension-point loaders that the lab's package root
        # adds today, so that a stand-alone lakehouse finds its model definitions and manifest
        # parsers.
        #
        # L2 archive core: the loader that registers archive.models_v1.
        (f"{PACKAGE}.archive", f"{PACKAGE}.archive.registry"),
        (f"{PACKAGE}.archive", f"{PACKAGE}.archive.models_v1"),
        #
        # L4 generic v2 archive: the loader that registers the v2 manifest parser.
        (f"{PACKAGE}.archive", f"{PACKAGE}.archive.generic"),
    )
)
"""What a package ``__init__`` may import; every other one imports nothing."""
REFUSED = (
    "data_platform_lab",
    "data_platform_access",
    "data_platform_pipelines",
    "data_platform",
)
"""Packages that must never be imported: the lab, the higher layers, the deployment repo."""


def _module_name(path: Path) -> str:
    parts = path.relative_to(SOURCE_ROOT.parent).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def _imported_names(tree: ast.AST) -> list[tuple[int, str]]:
    """Return ``(line, module name)`` for every import, including dynamic and relative ones."""
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend((node.lineno, alias.name) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                found.append((node.lineno, "." * node.level + (node.module or "")))
            elif node.module is not None:
                found.append((node.lineno, node.module))
        elif isinstance(node, ast.Call) and node.args:
            function = node.func
            name = (
                function.attr
                if isinstance(function, ast.Attribute)
                else function.id
                if isinstance(function, ast.Name)
                else None
            )
            target = node.args[0]
            if name in {"import_module", "__import__"}:
                if isinstance(target, ast.Constant) and isinstance(target.value, str):
                    found.append((node.lineno, target.value))
                else:
                    found.append((node.lineno, "<dynamic import>"))
    return found


def violations(source: str, module: str) -> list[str]:
    """Describe every import in ``source`` (the text of ``module``) the lakehouse may not make."""
    problems: list[str] = []
    for line, name in _imported_names(ast.parse(source)):
        if name.startswith("."):
            problems.append(f"{module}:{line} uses a relative import ({name})")
            continue
        top = name.split(".", 1)[0]
        if top in ALLOWED or top in sys.stdlib_module_names:
            continue
        if top in OPTIONAL_IMPORTS.get(module, frozenset()):
            continue
        problems.append(f"{module}:{line} imports {name}")
    return problems


def init_violations(source: str, package: str) -> list[str]:
    """Describe what a package ``__init__`` holds beyond its docstring and permitted imports."""
    tree = ast.parse(source)
    allowed = {name for owner, name in INIT_IMPORTS if owner == package}
    problems = [
        f"{package}:{line} imports {name}"
        for line, name in _imported_names(tree)
        if name not in allowed
    ]
    if not ast.get_docstring(tree):
        problems.append(f"{package} has no docstring")
    if package != PACKAGE and not allowed and len(tree.body) != 1:
        problems.append(f"{package} holds more than its docstring")
    return problems


def _sources() -> list[Path]:
    return sorted(SOURCE_ROOT.rglob("*.py"))


def test_the_scan_sees_the_whole_package() -> None:
    modules = {_module_name(path) for path in _sources()}
    assert set(SKELETON) <= modules


@pytest.mark.parametrize("path", _sources(), ids=_module_name)
def test_module_imports_only_what_its_layer_allows(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    assert violations(source, _module_name(path)) == []


@pytest.mark.parametrize(
    "path", sorted(SOURCE_ROOT.rglob("__init__.py")), ids=lambda path: _module_name(path)
)
def test_package_init_modules_import_nothing(path: Path) -> None:
    """Importing a subpackage never loads a driver: ``__init__`` modules hold no imports."""
    assert init_violations(path.read_text(encoding="utf-8"), _module_name(path)) == []


@pytest.mark.parametrize("package", REFUSED)
def test_the_check_refuses_the_lab_and_higher_layers(package: str) -> None:
    for source in (
        f"import {package}\n",
        f"from {package}.config import settings\n",
        f"import importlib\nimportlib.import_module('{package}.storage')\n",
    ):
        assert violations(source, f"{PACKAGE}.archive.catalogue")


@pytest.mark.parametrize(
    ("source", "module"),
    [
        ("import duckdb\n", f"{PACKAGE}.raw.mirror"),
        ("import duckdb\n", f"{PACKAGE}.archive.catalogue"),
        ("import importlib\nimportlib.import_module('duckdb')\n", f"{PACKAGE}.iceberg.catalog"),
        ("from pyiceberg.catalog import load_catalog\n", f"{PACKAGE}.curation.generic"),
        ("import pyarrow.parquet\n", f"{PACKAGE}.archive.partitioned"),
        ("def f():\n    import pyarrow\n", f"{PACKAGE}.curation.generic"),
        ("from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    import pyarrow\n", PACKAGE),
        ("import boto3\n", f"{PACKAGE}.raw.cli"),
        ("from botocore.config import Config\n", f"{PACKAGE}.archive.catalogue"),
        ("import pandas\n", f"{PACKAGE}.parquet.export"),
        ("import requests\n", f"{PACKAGE}.raw.mirror"),
        ("__import__(name)\n", PACKAGE),
        ("from . import mirror\n", f"{PACKAGE}.raw"),
        ("from .catalogue import DataCatalog\n", f"{PACKAGE}.archive.generic"),
    ],
)
def test_the_check_refuses_drivers_outside_their_extra_and_relative_imports(
    source: str, module: str
) -> None:
    assert violations(source, module)


def test_the_check_allows_the_standard_library_core_connectors_and_dataexcept() -> None:
    source = (
        "from __future__ import annotations\n"
        "import hashlib, json, os.path\n"
        "from collections.abc import Mapping\n"
        "from data_platform_core.config.extensions import ExtensionPoint\n"
        "from data_platform_connectors.object_storage.roles import StorageRole\n"
        "from data_platform_connectors.object_storage.s3 import S3BlobStore\n"
        "from data_platform_lakehouse.raw.mirror import RawPin\n"
        "from dataexcept import StorageError\n"
    )
    assert violations(source, f"{PACKAGE}.raw.inventory") == []


@pytest.mark.parametrize(
    ("module", "driver"),
    sorted((module, driver) for module, drivers in OPTIONAL_IMPORTS.items() for driver in drivers),
)
def test_the_check_allows_each_driver_in_its_own_module(module: str, driver: str) -> None:
    source = (
        "from importlib import import_module\n"
        f"driver = import_module({driver!r})\n"
        f"from {driver} import anything\n"
        "from data_platform_core.tables import canonical_sha256\n"
    )
    assert violations(source, module) == []


def test_every_driver_is_installed_by_an_optional_extra() -> None:
    project = tomllib.loads((REPOSITORY / "pyproject.toml").read_text(encoding="utf-8"))
    poetry = project["tool"]["poetry"]
    drivers = set().union(*OPTIONAL_IMPORTS.values())
    assert drivers <= set(EXTRAS), sorted(drivers - set(EXTRAS))
    for driver in drivers:
        assert poetry["dependencies"][driver]["optional"] is True, driver
        assert driver in poetry["extras"][EXTRAS[driver]], driver


@pytest.mark.parametrize(
    ("source", "package"),
    [
        ("import duckdb\n", f"{PACKAGE}.curation"),
        ('"""Docs."""\nfrom data_platform_lakehouse.raw import mirror\n', f"{PACKAGE}.raw"),
        ('"""Docs."""\ndef f():\n    from data_platform_lakehouse.archive import x\n', PACKAGE),
        ('"""Docs."""\nVALUE = 1\n', f"{PACKAGE}.iceberg"),
        ("VALUE = 1\n", f"{PACKAGE}.parquet"),
    ],
)
def test_the_init_check_refuses_imports_and_code(source: str, package: str) -> None:
    assert init_violations(source, package)
