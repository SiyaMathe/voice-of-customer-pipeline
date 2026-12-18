"""
tests/test_processing/test_gold_transformer.py
==============================================
Unit tests for GoldTransformer aggregations, using a local SparkSession
and a small synthetic Silver DataFrame.
"""

from datetime import date, timedelta
from pathlib import Path

import pytest
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.processing.gold_transformer import GoldTransformer

LINEAGE_COLUMNS = {
    "_source_file",
    "_ingestion_timestamp",
    "_batch_id",
    "_transformed_by",
    "_transformation_ts",
    "_pipeline_version",
}

SILVER_SCHEMA = StructType(
    [
        StructField("asin", StringType(), True),
        StructField("product_title", StringType(), True),
        StructField("product_category", StringType(), True),
        StructField("review_date", DateType(), True),
        StructField("rating", DoubleType(), True),
        StructField("sentiment_score", DoubleType(), True),
        StructField("is_verified_int", IntegerType(), True),
        StructField("review_length", IntegerType(), True),
    ]
)

D1 = date(2023, 8, 16)
D2 = date(2023, 8, 29)


@pytest.fixture
def gold_config():
    return {
        "pipeline": {"name": "test", "version": "9.9.9"},
        "layers": {
            "silver": {"path": "data/silver"},
            "gold_sentiment": {"path": "data/gold/daily"},
            "gold_product_health": {"path": "data/gold/health"},
        },
    }


@pytest.fixture
def transformer(gold_config):
    return GoldTransformer(gold_config, batch_id="batch-123")


@pytest.fixture
def silver_df(spark):
    rows = [
        # asin, title, category, date, rating, sentiment, verified, length
        ("A1", "Lip balm", "All Beauty", D1, 5.0, 1.0, 1, 10),
        ("A1", "Lip balm", "All Beauty", D1, 1.0, 0.0, 0, 20),
        ("A2", "Hair tie", "All Beauty", D1, 4.0, 0.75, 1, 30),
        ("A2", "Hair tie", "All Beauty", D2, 5.0, 1.0, 1, 40),
        # Rows that must be filtered out of one table or the other
        ("A3", "No date", "All Beauty", None, 3.0, 0.5, 1, 5),
        ("A4", "No category", None, D2, 3.0, 0.5, 1, 5),
        (None, "No asin", "All Beauty", D2, 3.0, 0.5, 1, 5),
    ]
    return spark.createDataFrame(rows, SILVER_SCHEMA)


# ==============================================================
# Construction
# ==============================================================


def test_paths_resolve_against_project_root(gold_config):
    gold_config["_project_root"] = "/project"
    t = GoldTransformer(gold_config, batch_id="b")
    assert Path(t.gold_sentiment_path) == Path("/project/data/gold/daily")
    assert Path(t.gold_product_health_path) == Path("/project/data/gold/health")


def test_paths_unchanged_without_project_root(transformer):
    assert transformer.gold_sentiment_path == "data/gold/daily"
    assert transformer.gold_product_health_path == "data/gold/health"


# ==============================================================
# Gold table 1: daily_sentiment_by_category
# ==============================================================


def test_daily_sentiment_drops_null_date_and_category(transformer, silver_df):
    rows = transformer._build_daily_sentiment(silver_df).collect()
    keys = {(r.review_date, r.product_category) for r in rows}
    # The null-asin row on D2 still counts: daily sentiment is per category
    assert keys == {(D1, "All Beauty"), (D2, "All Beauty")}


def test_daily_sentiment_metrics(transformer, silver_df):
    rows = {
        r.review_date: r
        for r in transformer._build_daily_sentiment(silver_df).collect()
    }
    day1 = rows[D1]
    assert day1.total_reviews == 3
    assert day1.avg_sentiment == pytest.approx(0.5833, abs=1e-4)
    assert day1.avg_rating == pytest.approx(3.33, abs=1e-2)
    assert day1.verified_review_pct == pytest.approx(0.6667, abs=1e-4)
    assert day1.positive_review_pct == pytest.approx(0.6667, abs=1e-4)
    assert day1.negative_review_pct == pytest.approx(0.3333, abs=1e-4)
    assert day1.avg_review_length == pytest.approx(20.0)


def test_daily_sentiment_is_ordered_by_date(transformer, silver_df):
    dates = [
        r.review_date for r in transformer._build_daily_sentiment(silver_df).collect()
    ]
    assert dates == sorted(dates)


# ==============================================================
# Gold table 2: product_health_scores
# ==============================================================


def test_product_health_one_row_per_asin_and_excludes_null_asin(transformer, silver_df):
    asins = [
        r.asin for r in transformer._build_product_health_scores(silver_df).collect()
    ]
    assert None not in asins
    assert len(asins) == len(set(asins))
    assert {"A1", "A2"} <= set(asins)


def test_product_health_totals_and_ratings(transformer, silver_df):
    rows = {
        r.asin: r for r in transformer._build_product_health_scores(silver_df).collect()
    }
    assert rows["A1"].total_reviews == 2
    assert rows["A1"].avg_rating == pytest.approx(3.0)
    assert rows["A1"].verified_pct == pytest.approx(0.5)
    assert rows["A2"].total_reviews == 2
    assert rows["A2"].avg_rating == pytest.approx(4.5)
    assert rows["A2"].verified_pct == pytest.approx(1.0)


def test_composite_health_score_in_unit_range_and_sorted_desc(transformer, silver_df):
    scores = [
        r.composite_health_score
        for r in transformer._build_product_health_scores(silver_df).collect()
        if r.composite_health_score is not None
    ]
    assert scores, "expected at least one scored product"
    assert all(0.0 <= s <= 1.0 for s in scores)
    assert scores == sorted(scores, reverse=True)


def test_healthier_product_scores_higher(transformer, silver_df):
    rows = {
        r.asin: r for r in transformer._build_product_health_scores(silver_df).collect()
    }
    assert rows["A2"].composite_health_score > rows["A1"].composite_health_score


def test_perfect_product_scores_near_upper_bound(spark, transformer):
    df = spark.createDataFrame(
        [("P1", "Perfect", "All Beauty", D1, 5.0, 1.0, 1, 10)] * 3,
        SILVER_SCHEMA,
    )
    (row,) = transformer._build_product_health_scores(df).collect()
    # 0.4 * 1.0 + 0.3 * 1.0 + 0.2 * 1.0 + 0.1 * log1p(3)/log1p(1000)
    assert row.composite_health_score == pytest.approx(0.9201, abs=1e-4)


# ==============================================================
# transform(): end-to-end with lineage
# ==============================================================


def test_transform_returns_both_tables_with_lineage(transformer, silver_df):
    df_daily, df_health = transformer.transform(silver_df)
    for df in (df_daily, df_health):
        assert LINEAGE_COLUMNS <= set(df.columns)
        row = df.first()
        assert row._batch_id == "batch-123"
        assert row._transformed_by == "GoldTransformer"
        assert row._pipeline_version == "9.9.9"
        assert row._source_file == "data/silver"


# ==============================================================
# Rolling windows
# ==============================================================

BASE = date(2023, 1, 1)


def _single_product(spark, days_and_sentiment):
    rows = [
        ("R1", "Rolling", "All Beauty", BASE + timedelta(days=d), 3.0, s, 1, 10)
        for d, s in days_and_sentiment
    ]
    return spark.createDataFrame(rows, SILVER_SCHEMA)


def test_rolling_90d_sentiment_excludes_reviews_older_than_90_days(spark, transformer):
    df = _single_product(spark, [(0, 0.0), (100, 1.0)])
    (row,) = transformer._build_product_health_scores(df).collect()
    assert row.avg_sentiment == pytest.approx(0.5)  # all-time
    assert row.rolling_90d_sentiment == pytest.approx(1.0)  # last 90 days only


def test_rolling_90d_sentiment_includes_reviews_within_90_days(spark, transformer):
    df = _single_product(spark, [(0, 0.0), (90, 1.0)])
    (row,) = transformer._build_product_health_scores(df).collect()
    assert row.rolling_90d_sentiment == pytest.approx(0.5)


def test_review_velocity_counts_only_last_30_days(spark, transformer):
    df = _single_product(spark, [(0, 0.5), (10, 0.5), (40, 0.5), (40, 0.5)])
    (row,) = transformer._build_product_health_scores(df).collect()
    assert row.total_reviews == 4
    # Window ending on day 40 covers days 10..40 -> 1 + 2 reviews
    assert row.review_velocity_30d == 3


def test_snapshot_uses_latest_day_regardless_of_input_order(spark, transformer):
    df = _single_product(spark, [(200, 1.0), (0, 0.0), (100, 0.0)]).repartition(3)
    (row,) = transformer._build_product_health_scores(df).collect()
    assert row.rolling_90d_sentiment == pytest.approx(1.0)
    assert row.review_velocity_30d == 1
