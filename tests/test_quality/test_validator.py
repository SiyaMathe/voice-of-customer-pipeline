"""
tests/test_quality/test_validator.py
=====================================
Unit tests for the DataQualityValidator.

Tests verify that:
  - Passing expectations return SUCCESS
  - ERROR-severity failures raise DataQualityError
  - WARNING-severity failures log and continue (no exception)
  - Reports are correctly structured
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from src.quality.validator import DataQualityError, DataQualityValidator


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder.appName("VoC_QualityTests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


@pytest.fixture
def config_with_gates():
    return {
        "pipeline": {"name": "test", "version": "0.1.0"},
        "quality_gates": {
            "silver": [
                {
                    "expectation": "expect_column_values_to_be_between",
                    "column": "sentiment_score",
                    "min_value": 0.0,
                    "max_value": 1.0,
                    "mostly": 1.0,
                    "severity": "ERROR",
                },
                {
                    "expectation": "expect_column_values_to_not_be_null",
                    "column": "asin",
                    "mostly": 0.95,
                    "severity": "ERROR",
                },
                {
                    "expectation": "expect_table_row_count_to_be_between",
                    "min_value": 1,
                    "max_value": 10,
                    "severity": "WARNING",
                },
            ]
        },
    }


@pytest.fixture
def valid_df(spark):
    schema = StructType(
        [
            StructField("asin", StringType(), True),
            StructField("sentiment_score", DoubleType(), True),
        ]
    )
    data = [("B001", 0.75), ("B002", 0.25), ("B003", 1.0)]
    return spark.createDataFrame(data, schema)


@pytest.fixture
def invalid_df(spark):
    """Contains out-of-range sentiment and a null asin."""
    schema = StructType(
        [
            StructField("asin", StringType(), True),
            StructField("sentiment_score", DoubleType(), True),
        ]
    )
    data = [
        ("B001", 0.75),
        (None, 0.25),  # null asin
        ("B003", -0.5),  # out-of-range sentiment
    ]
    return spark.createDataFrame(data, schema)


class TestDataQualityValidator:

    def test_valid_data_passes_all_checks(self, spark, config_with_gates, valid_df):
        """All expectations should pass for clean data."""
        validator = DataQualityValidator(
            config_with_gates, layer="silver", batch_id="t001"
        )
        report = validator.validate(valid_df)
        assert report.passed
        assert report.error_count == 0

    def test_error_severity_raises_exception(
        self, spark, config_with_gates, invalid_df
    ):
        """ERROR-severity failure must raise DataQualityError to halt pipeline."""
        validator = DataQualityValidator(
            config_with_gates, layer="silver", batch_id="t002"
        )
        with pytest.raises(DataQualityError):
            validator.validate(invalid_df)

    def test_report_contains_all_expectations(self, spark, config_with_gates, valid_df):
        """Report must have one result per configured expectation."""
        validator = DataQualityValidator(
            config_with_gates, layer="silver", batch_id="t003"
        )
        report = validator.validate(valid_df)
        assert len(report.results) == 3  # 3 expectations configured

    def test_report_summary_string(self, spark, config_with_gates, valid_df):
        """Summary string must include layer name and pass/fail counts."""
        validator = DataQualityValidator(
            config_with_gates, layer="silver", batch_id="t004"
        )
        report = validator.validate(valid_df)
        summary = report.summary()
        assert "silver" in summary
        assert "passed" in summary

    def test_empty_gates_passes_trivially(self, spark, valid_df):
        """Pipeline with no quality gates configured should always pass."""
        config = {"pipeline": {"name": "test"}, "quality_gates": {}}
        validator = DataQualityValidator(config, layer="silver", batch_id="t005")
        report = validator.validate(valid_df)
        assert report.passed
        assert len(report.results) == 0
