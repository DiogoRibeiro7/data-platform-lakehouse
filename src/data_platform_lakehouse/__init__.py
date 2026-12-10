"""Raw mirrors, Silver curation, the Parquet research archive and Iceberg tables.

``data_platform_lakehouse`` sits above ``data_platform_core`` and ``data_platform_connectors``:
it imports the Python standard library, core, connectors and DataExcept, and each driver (DuckDB,
pyarrow, PyIceberg) only in the modules that need it, as an optional extra. It never imports a
higher platform package (access, pipelines). Package ``__init__`` modules import nothing, so
importing a subpackage never loads a driver.

* :mod:`~data_platform_lakehouse.raw` - Bronze: the verified mirror of the public raw registry
  and its inventory;
* :mod:`~data_platform_lakehouse.curation` - Silver: generic curation of raw files into
  verified Parquet tables (``duckdb`` extra);
* :mod:`~data_platform_lakehouse.archive` - the content-addressed Parquet research archive:
  its catalogue and the v1, v2 (generic) and v3 (partitioned) manifests, all kept readable;
* :mod:`~data_platform_lakehouse.iceberg` - Apache Iceberg tables through PyIceberg
  (``iceberg`` extra);
* :mod:`~data_platform_lakehouse.parquet` - verified Parquet exports (``pyarrow`` extra).

Accepted dataset versions are immutable, every manifest version stays readable, and no Parquet
dataset is converted to Iceberg automatically.
"""

__version__ = "0.3.1"

__all__ = ["__version__"]
