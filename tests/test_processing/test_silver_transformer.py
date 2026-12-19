"""
tests/test_processing/test_silver_transformer.py
=================================================
Unit tests for SilverTransformer.

Senior Pattern: Testing with a local SparkSession (no cluster needed).
All transformation logic is tested in isolation from the pipeline.
Tests use small synthetic DataFrames that mirror the production schema.

Run with: pytest tests/ -v
"""

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.processing.silver_transformer import SilverTransformer

# ==============================================================
# Fixtures
# ==============================================================


@pytest.fixture
def sample_config():
    return {
        "pipeline": {
            "name": "test_pipeline",
            "version": "0.1.0",
            "environment": "test",
        },
        "layers": {
            "silver": {
                "path": "data/test_silver",
                "format": "delta",
                "mode": "merge",
                "merge_keys": ["asin", "user_id", "timestamp"],
            }
        },
        "skew_mitigation": {"enabled": True, "salt_buckets": 5},
        "audit": {
            "job_log_table": "audit.test_job_log",
            "lineage_table": "audit.test_lineage",
            "quarantine_table": "audit.test_quarantine",
        },
    }


@pytest.fixture
def sample_reviews_df(spark):
    """Minimal synthetic DataFrame matching the Amazon Reviews schema."""
    schema = StructType(
        [
            StructField("rating", DoubleType(), True),
            StructField("title", StringType(), True),
            StructField("text", StringType(), True),
            StructField("asin", StringType(), True),
            StructField("parent_asin", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("timestamp", LongType(), True),
            StructField("verified_purchase", BooleanType(), True),
            StructField("helpful_vote", LongType(), True),
            StructField("_source_file", StringType(), True),
            StructField("_ingestion_timestamp", StringType(), True),
            StructField("_salt", LongType(), True),
        ]
    )
    data = [
        (
            4.0,
            "Great product!",
            "Really loved <b>this</b> item!!!",
            "B001",
            "PB001",
            "U001",
            1_700_000_000_000,
            True,
            5,
            "file.parquet",
            "2024-01-01T00:00:00Z",
            2,
        ),
        (
            1.0,
            "Terrible",
            "Awful   product",
            "B002",
            "PB002",
            "U002",
            1_710_000_000_000,
            False,
            0,
            "file.parquet",
            "2024-01-01T00:00:00Z",
            3,
        ),
        (
            5.0,
            None,
            "Perfect",
            "B003",
            "PB003",
            "U003",
            1_720_000_000_000,
            True,
            2,
            "file.parquet",
            "2024-01-01T00:00:00Z",
            1,
        ),
    ]
    return spark.createDataFrame(data, schema)


@pytest.fixture
def sample_metadata_df(spark):
    """Minimal product metadata DataFrame."""
    data = [
        ("B001", "Moisturiser", "Beauty", 12.99, 4.2, 1500, 0),
        ("B001", "Moisturiser", "Beauty", 12.99, 4.2, 1500, 1),
        ("B001", "Moisturiser", "Beauty", 12.99, 4.2, 1500, 2),
        ("B001", "Moisturiser", "Beauty", 12.99, 4.2, 1500, 3),
        ("B001", "Moisturiser", "Beauty", 12.99, 4.2, 1500, 4),
        ("B002", "Shampoo", "Hair Care", 8.49, 3.1, 900, 0),
        ("B002", "Shampoo", "Hair Care", 8.49, 3.1, 900, 1),
        ("B002", "Shampoo", "Hair Care", 8.49, 3.1, 900, 2),
        ("B002", "Shampoo", "Hair Care", 8.49, 3.1, 900, 3),
        ("B002", "Shampoo", "Hair Care", 8.49, 3.1, 900, 4),
    ]
    schema = StructType(
        [
            StructField("asin", StringType(), True),
            StructField("title", StringType(), True),
            StructField("main_category", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("average_rating", DoubleType(), True),
            StructField("rating_number", LongType(), True),
            StructField("_salt", LongType(), True),
        ]
    )
    return spark.createDataFrame(data, schema)


# ==============================================================
# Tests: Text Normalisation
# ==============================================================


class TestTextNormalisation:

    def test_html_tags_removed(self, spark, sample_config, sample_reviews_df):
        """HTML tags like <b> and <br/> must be stripped from review text."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_cleaned = transformer._normalise_text(sample_reviews_df)
        texts = [r["review_text_clean"] for r in df_cleaned.collect()]
        for text in texts:
            assert "<b>" not in text
            assert "<br" not in text

    def test_text_is_lowercased(self, spark, sample_config, sample_reviews_df):
        """All review text must be lowercased after normalisation."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_cleaned = transformer._normalise_text(sample_reviews_df)
        texts = [
            r["review_text_clean"]
            for r in df_cleaned.collect()
            if r["review_text_clean"]
        ]
        for text in texts:
            assert text == text.lower(), f"Text not lowercased: '{text}'"

    def test_whitespace_normalised(self, spark, sample_config, sample_reviews_df):
        """Multiple whitespace characters must be collapsed to single spaces."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_cleaned = transformer._normalise_text(sample_reviews_df)
        texts = [
            r["review_text_clean"]
            for r in df_cleaned.collect()
            if r["review_text_clean"]
        ]
        for text in texts:
            assert "  " not in text, f"Double spaces found in: '{text}'"

    def test_title_and_body_concatenated(self, spark, sample_config, sample_reviews_df):
        """review_text_clean must contain text from both title AND body."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_cleaned = transformer._normalise_text(sample_reviews_df)
        # First row has title "Great product!" and text containing "this"
        first_row = (
            df_cleaned.filter(F.col("asin") == "B001")
            .select("review_text_clean")
            .first()
        )
        assert "great product" in first_row["review_text_clean"]
        assert "loved" in first_row["review_text_clean"]


# ==============================================================
# Tests: Feature Engineering
# ==============================================================


class TestFeatureEngineering:

    def test_sentiment_score_range(self, spark, sample_config, sample_reviews_df):
        """Sentiment score must be in [0.0, 1.0] for all valid ratings."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_c = transformer._normalise_text(sample_reviews_df)
        df_f = transformer._engineer_features(df_c)
        scores = [r["sentiment_score"] for r in df_f.collect()]
        for score in scores:
            assert 0.0 <= score <= 1.0, f"Score out of range: {score}"

    def test_rating_1_maps_to_sentiment_0(
        self, spark, sample_config, sample_reviews_df
    ):
        """Rating of 1.0 must map to sentiment_score of 0.0."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_c = transformer._normalise_text(sample_reviews_df)
        df_f = transformer._engineer_features(df_c)
        row = df_f.filter(F.col("asin") == "B002").select("sentiment_score").first()
        assert row["sentiment_score"] == pytest.approx(0.0)

    def test_rating_5_maps_to_sentiment_1(
        self, spark, sample_config, sample_reviews_df
    ):
        """Rating of 5.0 must map to sentiment_score of 1.0."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_c = transformer._normalise_text(sample_reviews_df)
        df_f = transformer._engineer_features(df_c)
        row = df_f.filter(F.col("asin") == "B003").select("sentiment_score").first()
        assert row["sentiment_score"] == pytest.approx(1.0)

    def test_review_length_positive(self, spark, sample_config, sample_reviews_df):
        """review_length must be a positive integer for non-empty reviews."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_c = transformer._normalise_text(sample_reviews_df)
        df_f = transformer._engineer_features(df_c)
        lengths = [r["review_length"] for r in df_f.collect()]
        assert all(val > 0 for val in lengths)

    def test_review_date_not_null(self, spark, sample_config, sample_reviews_df):
        """review_date must be non-null for all rows with valid timestamps."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_c = transformer._normalise_text(sample_reviews_df)
        df_f = transformer._engineer_features(df_c)
        null_dates = df_f.filter(F.col("review_date").isNull()).count()
        assert null_dates == 0


# ==============================================================
# Tests: Lineage Columns (BaseTransformer)
# ==============================================================


class TestLineageColumns:

    def test_all_lineage_columns_present(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        """All six lineage columns must be present in the Silver output."""
        transformer = SilverTransformer(sample_config, batch_id="batchABC")
        df_silver = transformer.transform(
            df_bronze=sample_reviews_df,
            df_metadata=sample_metadata_df,
            source_path="test/bronze",
            ingestion_ts="2024-01-01T00:00:00Z",
        )
        lineage_cols = [
            "_source_file",
            "_ingestion_timestamp",
            "_batch_id",
            "_transformed_by",
            "_transformation_ts",
            "_pipeline_version",
        ]
        for col in lineage_cols:
            assert col in df_silver.columns, f"Missing lineage column: {col}"

    def test_batch_id_propagated(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        """_batch_id must match the batch_id passed to the transformer."""
        transformer = SilverTransformer(sample_config, batch_id="batchABC")
        df_silver = transformer.transform(
            df_bronze=sample_reviews_df,
            df_metadata=sample_metadata_df,
            source_path="test/bronze",
            ingestion_ts="2024-01-01T00:00:00Z",
        )
        batch_ids = {r["_batch_id"] for r in df_silver.select("_batch_id").collect()}
        assert batch_ids == {"batchABC"}

    def test_transformed_by_is_class_name(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        """_transformed_by must be the transformer class name for traceability."""
        transformer = SilverTransformer(sample_config, batch_id="test123")
        df_silver = transformer.transform(
            df_bronze=sample_reviews_df,
            df_metadata=sample_metadata_df,
            source_path="test/bronze",
            ingestion_ts="2024-01-01T00:00:00Z",
        )
        transformed_by = df_silver.select("_transformed_by").first()["_transformed_by"]
        assert transformed_by == "SilverTransformer"


# ==============================================================
# Tests: Merge keys and idempotent upsert
# ==============================================================


def _silver(transformer, reviews_df, metadata_df):
    return transformer.transform(
        df_bronze=reviews_df,
        df_metadata=metadata_df,
        source_path="test/bronze",
        ingestion_ts="2024-01-01T00:00:00Z",
    )


class TestMergeKeys:

    def test_silver_schema_contains_all_merge_keys(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        transformer = SilverTransformer(sample_config, batch_id="t")
        df_silver = _silver(transformer, sample_reviews_df, sample_metadata_df)
        for key in transformer.merge_keys:
            assert key in df_silver.columns, f"Merge key missing: {key}"

    def test_duplicate_merge_keys_are_collapsed(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        doubled = sample_reviews_df.unionByName(sample_reviews_df)
        transformer = SilverTransformer(sample_config, batch_id="t")
        df_silver = _silver(transformer, doubled, sample_metadata_df)
        keys = transformer.merge_keys
        assert df_silver.count() == sample_reviews_df.count()
        assert df_silver.select(*keys).distinct().count() == df_silver.count()

    def test_dedup_keeps_most_helpful_row(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        more_helpful = sample_reviews_df.filter(F.col("asin") == "B001").withColumn(
            "helpful_vote", F.lit(99).cast("long")
        )
        transformer = SilverTransformer(sample_config, batch_id="t")
        df_silver = _silver(
            transformer,
            sample_reviews_df.unionByName(more_helpful),
            sample_metadata_df,
        )
        (row,) = df_silver.filter(F.col("asin") == "B001").collect()
        assert row["helpful_vote"] == 99

    def test_upsert_twice_is_idempotent(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df, tmp_path
    ):
        """Second run goes through MERGE INTO and must not add rows."""
        sample_config["_project_root"] = str(tmp_path)
        transformer = SilverTransformer(sample_config, batch_id="t")
        df_silver = _silver(transformer, sample_reviews_df, sample_metadata_df)

        transformer.upsert_to_delta(spark, df_silver)  # create
        transformer.upsert_to_delta(spark, df_silver)  # merge

        table = spark.read.format("delta").load(transformer.output_path)
        assert table.count() == sample_reviews_df.count()


class TestSaltedJoin:

    def test_metadata_joins_whatever_salt_the_loader_assigned(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        """
        The loader may salt with more buckets than Silver explodes the
        metadata into (50 vs 5 locally). Every review must still match.
        """
        reviews = sample_reviews_df.withColumn("_salt", F.lit(42).cast("long"))
        transformer = SilverTransformer(sample_config, batch_id="t")
        df_silver = _silver(transformer, reviews, sample_metadata_df)
        rows = {r["asin"]: r for r in df_silver.collect()}
        assert rows["B001"]["product_title"] == "Moisturiser"
        assert rows["B002"]["product_title"] == "Shampoo"
        assert rows["B002"]["product_category"] == "Hair Care"

    def test_salted_join_does_not_duplicate_reviews(
        self, spark, sample_config, sample_reviews_df, sample_metadata_df
    ):
        transformer = SilverTransformer(sample_config, batch_id="t")
        df_silver = _silver(transformer, sample_reviews_df, sample_metadata_df)
        assert df_silver.count() == sample_reviews_df.count()

    def test_parent_keyed_metadata_matches_variant_reviews(
        self, spark, sample_config, sample_reviews_df
    ):
        """
        Amazon 2023 metadata is keyed by parent_asin. A review of a variant
        (asin != parent_asin) must still get its parent product's metadata.
        """
        metadata = spark.createDataFrame(
            [("PB001", "Moisturiser", "All Beauty"), ("PB002", "Shampoo", "Hair")],
            "parent_asin string, title string, main_category string",
        )
        transformer = SilverTransformer(sample_config, batch_id="t")
        df_silver = _silver(transformer, sample_reviews_df, metadata)
        rows = {r["asin"]: r for r in df_silver.collect()}
        # Reviews B001/B002 are variants of parents PB001/PB002
        assert rows["B001"]["product_title"] == "Moisturiser"
        assert rows["B002"]["product_title"] == "Shampoo"
        assert rows["B003"]["product_title"] is None  # PB003 has no metadata
        assert rows["B001"]["parent_asin"] == "PB001"
