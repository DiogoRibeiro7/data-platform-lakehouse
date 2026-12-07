"""The content-addressed Parquet research archive: its catalogue and every manifest version.

The archive modules look up model definitions and manifest parsers in the registry of
:mod:`~data_platform_lakehouse.archive.registry` instead of importing them. This package adds
the loaders of its own frozen v1 model definitions
(:mod:`~data_platform_lakehouse.archive.models_v1`) and of the schema version 2 manifest parser
for generic Silver tables (:mod:`~data_platform_lakehouse.archive.generic`), as the lab's
package root does for the lab's. Python imports this module before any module of the package,
so the loaders are in place before the first lookup, which runs them; importing the package
imports neither module. A composition root may register more definitions, and must not register
different ones under these dataset IDs.
"""

import data_platform_lakehouse.archive.registry as _registry


def _register_model_definitions() -> None:
    """Register the frozen v1 model definitions with the research archive."""
    import data_platform_lakehouse.archive.models_v1 as models_v1

    models_v1.register()


def _register_manifest_parsers() -> None:
    """Register the generic Silver (schema version 2) catalogue manifest parser."""
    import data_platform_lakehouse.archive.generic as generic

    generic.register()


_registry.MODELS.add_loader(_register_model_definitions)
_registry.MANIFEST_PARSERS.add_loader(_register_manifest_parsers)
