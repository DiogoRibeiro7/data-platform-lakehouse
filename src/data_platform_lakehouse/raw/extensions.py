"""Extension points of the raw mirror; consumer contract formats live in a higher layer.

The raw-data command resolves ``--contract`` batches through the registered resolver. A
composition root adds the loader of :data:`CONTRACT_RESOLVERS` (see
:mod:`data_platform_core.config.extensions`).
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from data_platform_core.config.extensions import ExtensionPoint, RegistryError

from data_platform_lakehouse.raw.mirror import RawResolver

ContractResolver = Callable[[RawResolver, tuple[Path, ...], Path], dict[str, object]]
"""Validate a batch of consumer contract files, then materialise them in a workspace."""

CONTRACT_RESOLVERS = ExtensionPoint("raw contract resolvers")
"""Loaded before the raw-data command looks up its contract resolver."""

_resolvers: list[ContractResolver] = []


def register_contract_resolver(resolver: ContractResolver) -> None:
    """Resolve ``--contract`` batches with ``resolver``.

    Registering the same resolver again is a no-op; a different one raises
    :class:`~data_platform_core.config.extensions.RegistryError`.
    """
    if not _resolvers:
        _resolvers.append(resolver)
    elif _resolvers[0] != resolver:
        raise RegistryError("A raw contract resolver is already registered.")


def contract_resolver() -> ContractResolver:
    """Return the registered contract resolver, loading registrations first."""
    CONTRACT_RESOLVERS.load()
    if not _resolvers:
        raise RegistryError("No raw contract resolver is registered.")
    return _resolvers[0]
