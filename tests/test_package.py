"""Package surface: every module imports, the pins and extras are the planned ones."""

from __future__ import annotations

import importlib
import importlib.metadata
import pkgutil
import subprocess
import sys
import textwrap
import tomllib
from pathlib import Path

import pytest

import data_platform_lakehouse

DISTRIBUTION = "data-platform-lakehouse"
REPOSITORY = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = Path(data_platform_lakehouse.__file__ or "").parent
MODULES = sorted(
    info.name
    for info in pkgutil.walk_packages(
        data_platform_lakehouse.__path__, f"{data_platform_lakehouse.__name__}."
    )
)
SUBPACKAGES = ("raw", "archive", "curation", "iceberg", "parquet")
CORE_PIN = "data-platform-core.git@v0.2.1"
CONNECTORS_PIN = "data-platform-connectors.git@v0.2.1"
DRIVERS = (
    "duckdb",
    "pyarrow",
    "pyiceberg",
    "s3fs",
    "sqlalchemy",
    "psycopg",
    "psycopg_binary",
    "psycopg2",
    "boto3",
    "botocore",
    "s3transfer",
)
"""The optional drivers, and the S3 SDK the lakehouse reaches only through connectors."""
LOCKED = {"duckdb": "2.0.1", "pyarrow": "26.0.1", "pyiceberg": "0.11.1"}
"""The versions in the lab's lock: the Parquet bytes the archive writes depend on the first two."""


def _requirements(distribution: str = DISTRIBUTION) -> list[str]:
    return importlib.metadata.requires(distribution) or []


def _requirement(name: str, distribution: str = DISTRIBUTION) -> str:
    found = [
        item
        for item in _requirements(distribution)
        if item.lower().replace("_", "-").startswith((f"{name} ", f"{name}[", f"{name}("))
    ]
    assert len(found) == 1, (name, found)
    return found[0]


def _run(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *MODULES],
        capture_output=True,
        text=True,
        check=False,
    )


def test_version_matches_the_distribution() -> None:
    assert data_platform_lakehouse.__version__ == importlib.metadata.version(DISTRIBUTION)


def test_the_distribution_requires_core_connectors_with_s3_and_dataexcept() -> None:
    assert CORE_PIN in _requirement("data-platform-core")
    connectors = _requirement("data-platform-connectors")
    assert connectors.startswith("data-platform-connectors[s3] @ "), connectors
    assert CONNECTORS_PIN in connectors and "extra ==" not in connectors
    assert _requirement("dataexcept") == "DataExcept (==1.2.0)"


def test_the_core_pin_agrees_with_connectors() -> None:
    """Two tags of one package cannot be installed together, so both name the same core tag."""
    ours = _requirement("data-platform-core")
    theirs = _requirement("data-platform-core", "data-platform-connectors")
    assert ours.split(" @ ", 1)[1] == theirs.split(" @ ", 1)[1]


def test_the_distribution_offers_the_duckdb_pyarrow_and_iceberg_extras() -> None:
    """The lab's constraints: DuckDB 2.x from 2.0.1, PyIceberg 0.11.1 with the lab's extras.

    The iceberg extra also installs psycopg 3, the driver of the SQLAlchemy dialect that the lab's
    catalogue URI selects (pyiceberg's sql-postgres extra installs psycopg2 instead).
    """
    assert _requirement("duckdb") == 'duckdb (>=2.0.1,<3.0) ; extra == "duckdb"'
    assert _requirement("pyarrow") == 'pyarrow (>=17.0.0) ; extra == "pyarrow"'
    assert _requirement("pyiceberg") == (
        'pyiceberg[pyarrow,s3fs,sql-postgres] (==0.11.1) ; extra == "iceberg"'
    )
    assert _requirement("psycopg") == 'psycopg[binary] (>=3.2,<4.0) ; extra == "iceberg"'
    assert importlib.metadata.metadata(DISTRIBUTION).get_all("Provides-Extra") == [
        "duckdb",
        "iceberg",
        "pyarrow",
    ]


def test_the_lock_keeps_the_lab_s_versions() -> None:
    lock = tomllib.loads((REPOSITORY / "poetry.lock").read_text(encoding="utf-8"))
    versions = {package["name"]: package["version"] for package in lock["package"]}
    assert {name: versions.get(name) for name in LOCKED} == LOCKED


def test_the_scaffold_ships_every_subpackage_and_the_typing_marker() -> None:
    assert {f"{data_platform_lakehouse.__name__}.{name}" for name in SUBPACKAGES} <= set(MODULES)
    assert (PACKAGE_ROOT / "py.typed").is_file()


@pytest.mark.parametrize("name", MODULES)
def test_every_module_imports(name: str) -> None:
    importlib.import_module(name)


def test_importing_every_module_loads_no_driver() -> None:
    """Drivers are imported on first use, never at module import, even when installed."""
    result = _run(
        f"""
        import importlib, sys
        for name in sys.argv[1:]:
            importlib.import_module(name)
        loaded = {{name.split(".")[0] for name in sys.modules}}
        assert not loaded & set({DRIVERS!r}), sorted(loaded)
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_any_driver() -> None:
    """With no extra installed at all, every module still imports."""
    result = _run(
        f"""
        import importlib, sys
        for driver in {DRIVERS!r}:
            sys.modules[driver] = None  # as if no extra were installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        """
    )
    assert result.returncode == 0, result.stderr
