"""
tests/test_utils/test_catalog.py
================================
Audit tables must stay writable and queryable across Spark sessions
when the local in-memory catalog forgets them.
"""

import shutil
import uuid
from urllib.parse import urlparse
from urllib.request import url2pathname

import pytest

from src.utils.catalog import (
    register_existing_delta_table,
    warehouse_table_location,
)


def _local_path(location: str) -> str:
    """Turn a file: URI from the warehouse conf into a local path."""
    if location.startswith("file:"):
        return url2pathname(urlparse(location).path)
    return location


@pytest.fixture
def orphan_table(spark):
    """A Delta table on disk in the warehouse but unknown to the catalog."""
    db = f"test_audit_{uuid.uuid4().hex[:8]}"
    table = f"{db}.job_run_log"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    location = warehouse_table_location(spark, table)
    spark.createDataFrame(
        [("b1", "STEP")], "batch_id string, step string"
    ).write.format("delta").save(location)
    yield table
    spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
    shutil.rmtree(_local_path(location), ignore_errors=True)


def test_orphaned_table_is_registered_and_readable(spark, orphan_table):
    assert not spark.catalog.tableExists(orphan_table)
    assert register_existing_delta_table(spark, orphan_table) is True
    assert spark.table(orphan_table).count() == 1


def test_append_works_after_registration(spark, orphan_table):
    register_existing_delta_table(spark, orphan_table)
    spark.createDataFrame(
        [("b2", "STEP")], "batch_id string, step string"
    ).write.format("delta").mode("append").saveAsTable(orphan_table)
    assert spark.table(orphan_table).count() == 2


def test_second_call_is_a_no_op(spark, orphan_table):
    assert register_existing_delta_table(spark, orphan_table) is True
    assert register_existing_delta_table(spark, orphan_table) is False


def test_missing_table_is_not_registered(spark):
    table = f"test_audit_{uuid.uuid4().hex[:8]}.nothing_here"
    assert register_existing_delta_table(spark, table) is False
    assert not spark.catalog.tableExists(table)
