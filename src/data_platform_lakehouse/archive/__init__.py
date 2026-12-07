"""The content-addressed Parquet research archive: its catalogue and every manifest version.

The archive modules look up model definitions in the registry of
:mod:`~data_platform_lakehouse.archive.registry` instead of importing them. This package adds
the loader of its own frozen v1 model definitions
(:mod:`~data_platform_lakehouse.archive.models_v1`), as the lab's package root does for the
lab's. Python imports this module before any module of the package, so the loader is in place
before the first lookup, which runs it; importing the package does not import the definitions.
A composition root may register more definitions, and must not register different ones under
these dataset IDs.
"""

import data_platform_lakehouse.archive.registry as _registry


def _register_model_definitions() -> None:
    """Register the frozen v1 model definitions with the research archive."""
    import data_platform_lakehouse.archive.models_v1 as models_v1

    models_v1.register()


_registry.MODELS.add_loader(_register_model_definitions)
