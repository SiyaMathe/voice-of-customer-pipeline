"""
tests/test_ingestion/test_sanitise_columns.py
=============================================
Unit tests for the metadata column-name sanitiser.
"""

from src.ingestion.loader import _sanitise_column_names


def _columns_after_sanitise(spark, columns):
    df = spark.createDataFrame([tuple(range(len(columns)))], [f"c{i}" for i in columns])
    return _sanitise_column_names(df.toDF(*columns)).columns


def test_spaces_and_symbols_become_snake_case(spark):
    cols = _columns_after_sanitise(spark, ["assembly required", "Item  Weight", "a-b"])
    assert cols == ["assembly_required", "item_weight", "a_b"]


def test_clean_names_are_unchanged(spark):
    cols = _columns_after_sanitise(spark, ["asin", "price", "main_category"])
    assert cols == ["asin", "price", "main_category"]


def test_duplicate_names_get_numeric_suffix(spark):
    cols = _columns_after_sanitise(
        spark, ["assembly required", "Assembly Required", "assembly_required"]
    )
    assert cols == ["assembly_required", "assembly_required_1", "assembly_required_2"]


def test_leading_and_trailing_separators_are_stripped(spark):
    assert _columns_after_sanitise(spark, [" _price_ "]) == ["price"]
