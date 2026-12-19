"""
src/utils/catalog.py
====================
Helpers for keeping audit tables queryable across Spark sessions.

Locally, Spark uses an in-memory catalog: table definitions vanish when
the session ends, but the Delta files stay in the warehouse directory.
The next session's ``saveAsTable(..., mode="append")`` then refuses to
create a table over the non-empty location, so audit writes fail.

``register_existing_delta_table`` re-attaches such a table to the
catalog at startup. On Databricks (Unity Catalog / Hive metastore) the
table is already registered and this is a no-op.
"""

from __future__ import annotations

import logging

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

logger = logging.getLogger("VoC.Catalog")


def warehouse_table_location(spark: SparkSession, table: str) -> str:
    """Default managed-table location for ``db.table`` in the warehouse."""
    db, name = table.split(".", 1)
    warehouse = spark.conf.get("spark.sql.warehouse.dir") or "spark-warehouse"
    return f"{warehouse.rstrip('/')}/{db}.db/{name}"


def register_existing_delta_table(spark: SparkSession, table: str) -> bool:
    """
    Register ``db.table`` in the catalog if its Delta files already exist
    in the warehouse but the catalog does not know about it.

    Returns:
        True if the table was registered by this call, False otherwise.
    """
    if spark.catalog.tableExists(table):
        return False
    location = warehouse_table_location(spark, table)
    if not DeltaTable.isDeltaTable(spark, location):
        return False
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table} USING DELTA LOCATION '{location}'")
    logger.info("Re-registered existing Delta table %s at %s", table, location)
    return True
