"""Extension points and the model definitions registry of the generic research archive.

The archive modules (catalogue, generic archive and the research-data command) must not
import domain model definitions, article contracts or deployment code. Those layers register
what they provide, and the archive looks it up. Every lookup first loads the matching
extension point (see :mod:`data_platform_core.config.extensions`). The
``data_platform_lakehouse.archive`` package, which Python imports before any of its modules,
adds the loader of the frozen v1 model definitions; a composition root adds the other loaders.
A definitions lookup that still finds nothing raises :class:`RegistryError` rather than
treating every static table as unknown.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.extensions import RegistryError as RegistryError

UnitResolver = Callable[[str], str | None]

MODELS = ExtensionPoint("research model definitions")
"""Loaded before every lookup of registered model definitions or their column units."""

MANIFEST_PARSERS = ExtensionPoint("research catalogue manifest parsers")
"""Loaded before the catalogue looks up a parser for a manifest schema version above 1."""

COMMANDS = ExtensionPoint("research-data operations")
"""Loaded before the research-data command builds its parser."""


@dataclass(frozen=True, slots=True)
class Definition:
    """A stable, namespaced table contract, independent of any deployed vintage."""

    dataset_id: str
    layer: str
    description: str
    columns: tuple[tuple[str, str], ...]
    grain: tuple[str, ...]
    year_column: str | None
    geography_column: str | None
    sources: tuple[str, ...]
    postgres_relation: str | None = None

    @property
    def name(self) -> str:
        """Return the existing physical table name."""
        return self.dataset_id.split(".")[1]


_lock = threading.Lock()
_definitions: dict[str, Definition] = {}
_units: dict[str, UnitResolver] = {}


def register_definitions(items: Iterable[Definition], *, unit: UnitResolver) -> None:
    """Register static model definitions and the unit resolver for their columns.

    Registering an identical definition with the same resolver again is a no-op; anything
    else under a registered dataset ID raises :class:`RegistryError` and registers nothing.
    """
    staged: dict[str, Definition] = {}
    for item in items:
        if staged.setdefault(item.dataset_id, item) != item:
            raise RegistryError(f"Conflicting model definition for {item.dataset_id}.")
    with _lock:
        for dataset_id, item in staged.items():
            known = _definitions.get(dataset_id)
            if known is not None and (known != item or _units[dataset_id] != unit):
                raise RegistryError(f"Conflicting model definition for {dataset_id}.")
        for dataset_id, item in staged.items():
            _definitions[dataset_id] = item
            _units[dataset_id] = unit


def definitions() -> Mapping[str, Definition]:
    """Return a read-only snapshot of the registered definitions, keyed by dataset ID."""
    MODELS.load()
    with _lock:
        snapshot = dict(_definitions)
    if not snapshot:
        raise RegistryError("No analytical model definitions are registered.")
    return MappingProxyType(snapshot)


def columns(definition: Definition) -> list[dict[str, str | None]]:
    """Return machine-readable names, physical types and unit metadata.

    Units come from the resolver registered with the definition. A table that is not a
    registered definition, such as a generic Silver table, has no unit metadata here.
    """
    MODELS.load()
    unit = _units.get(definition.dataset_id)
    if unit is None or _definitions.get(definition.dataset_id) != definition:
        return [{"name": name, "type": dtype, "unit": None} for name, dtype in definition.columns]
    return [{"name": name, "type": dtype, "unit": unit(name)} for name, dtype in definition.columns]
