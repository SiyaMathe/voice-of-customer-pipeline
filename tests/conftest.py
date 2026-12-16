"""
tests/conftest.py
=================
Shared fixtures.

A single Delta-enabled local SparkSession is shared by every test module.
Spark only loads extra JARs when the JVM first starts, so per-module
sessions with different configs break depending on test order.
"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Local SparkSession for testing — created once per test session."""
    return (
        SparkSession.builder.appName("VoC_Tests")
        .master("local[2]")
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")  # Fast for tests
        .getOrCreate()
    )
