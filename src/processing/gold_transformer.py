"""
src/processing/gold_transformer.py
====================================
Silver → Gold transformation layer.

Produces two business-ready Gold tables:

  1. daily_sentiment_by_category
     Daily sentiment trends aggregated by product category.
     Powers the "Voice of Customer" BI dashboard in Power BI.
     Partitioned by review_date for efficient time-range queries.

  2. product_health_scores
     Per-product health metrics: rolling average sentiment,
     review velocity, verified purchase ratio, and a composite
     "Product Health Score" used by category managers to identify
     products at risk of negative perception before it compounds.

Senior Patterns:
  - Window functions for rolling aggregations (no shuffle-heavy groupBy)
  - Explicit partition pruning via review_date in write strategy
  - Lineage fully propagated from Silver via BaseTransformer
  - Both tables are overwritten (Gold is always reproducible from Silver)
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.base import BaseTransformer


class GoldTransformer(BaseTransformer):
    """
    Produces Gold-layer business-ready aggregation tables.

    Args:
        config   : Full pipeline config dict.
        batch_id : UUID for this pipeline run.
    """

    def __init__(self, config: dict, batch_id: str) -> None:
        from pathlib import Path

        super().__init__(config, batch_id)
        project_root = config.get("_project_root", "")

        def _resolve(rel: str) -> str:
            return str(Path(project_root) / rel) if project_root else rel

        self.gold_sentiment_path = _resolve(config["layers"]["gold_sentiment"]["path"])
        self.gold_product_health_path = _resolve(
            config["layers"]["gold_product_health"]["path"]
        )

    # ----------------------------------------------------------
    # Public API
    # ----------------------------------------------------------

    def transform(
        self, df_silver: DataFrame, **kwargs: Any
    ) -> tuple[DataFrame, DataFrame]:
        """
        Produce both Gold tables from the Silver DataFrame.

        Returns:
            (df_daily_sentiment, df_product_health)
        """
        df_daily = self._build_daily_sentiment(df_silver)
        df_daily = self._attach_lineage_columns(
            df_daily,
            source_path=self.config["layers"]["silver"]["path"],
            ingestion_ts=None,
        )

        df_health = self._build_product_health_scores(df_silver)
        df_health = self._attach_lineage_columns(
            df_health,
            source_path=self.config["layers"]["silver"]["path"],
            ingestion_ts=None,
        )

        return df_daily, df_health

    def write_gold_tables(
        self,
        spark: SparkSession,
        df_daily: DataFrame,
        df_health: DataFrame,
    ) -> tuple[int, int]:
        """
        Write both Gold tables to Delta Lake.

        Gold is always OVERWRITTEN — it is fully reproducible
        from the Silver layer on any replay run.

        Returns:
            (daily_count, health_count)
        """
        (
            df_daily.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("review_date")
            .save(self.gold_sentiment_path)
        )
        daily_count = df_daily.count()

        (
            df_health.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(self.gold_product_health_path)
        )
        health_count = df_health.count()

        return daily_count, health_count

    # ----------------------------------------------------------
    # Gold Table 1: Daily Sentiment by Category
    # ----------------------------------------------------------

    def _build_daily_sentiment(self, df: DataFrame) -> DataFrame:
        """
        Aggregate daily sentiment metrics per product category.

        Output columns:
          review_date, product_category,
          total_reviews, avg_sentiment, avg_rating,
          verified_review_pct, positive_review_pct (rating >= 4),
          negative_review_pct (rating <= 2)
        """
        return (
            df.filter(F.col("review_date").isNotNull())
            .filter(F.col("product_category").isNotNull())
            .groupBy("review_date", "product_category")
            .agg(
                F.count("*").alias("total_reviews"),
                F.round(F.avg("sentiment_score"), 4).alias("avg_sentiment"),
                F.round(F.avg("rating"), 2).alias("avg_rating"),
                F.round(F.sum("is_verified_int") / F.count("*"), 4).alias(
                    "verified_review_pct"
                ),
                F.round(
                    F.sum(F.when(F.col("rating") >= 4.0, 1).otherwise(0))
                    / F.count("*"),
                    4,
                ).alias("positive_review_pct"),
                F.round(
                    F.sum(F.when(F.col("rating") <= 2.0, 1).otherwise(0))
                    / F.count("*"),
                    4,
                ).alias("negative_review_pct"),
                F.avg("review_length").alias("avg_review_length"),
            )
            .orderBy("review_date", "product_category")
        )

    # ----------------------------------------------------------
    # Gold Table 2: Product Health Scores
    # ----------------------------------------------------------

    def _build_product_health_scores(self, df: DataFrame) -> DataFrame:
        """
        Compute per-product health metrics with rolling window aggregations.

        Senior Pattern: Window functions avoid a costly full shuffle.
        The 90-day rolling average is computed per ASIN ordered by
        review_date using Spark's native Window API.

        Output columns:
          asin, product_title, product_category,
          total_reviews, avg_rating, avg_sentiment,
          rolling_90d_sentiment, review_velocity_30d,
          verified_pct, composite_health_score (0.0 → 1.0)
        """
        # Range windows need a numeric ordering key. Casting a DateType
        # column to long returns NULL in Spark 3.x, which would make every
        # row a peer and collapse the window to the whole partition, so
        # order by days since epoch instead.
        day_number = F.datediff(F.col("review_date"), F.lit("1970-01-01"))

        # Window: per ASIN, ordered by date, 90-day rolling
        window_90d = Window.partitionBy("asin").orderBy(day_number).rangeBetween(-90, 0)

        # Window: per ASIN, 30-day rolling for velocity
        window_30d = Window.partitionBy("asin").orderBy(day_number).rangeBetween(-30, 0)

        # Step 1: ASIN-level base aggregation
        df_base = (
            df.filter(F.col("asin").isNotNull())
            .groupBy(
                "asin",
                "product_title",
                "product_category",
                "review_date",
            )
            .agg(
                F.count("*").alias("daily_reviews"),
                F.avg("sentiment_score").alias("daily_avg_sentiment"),
                F.avg("rating").alias("daily_avg_rating"),
                F.avg("is_verified_int").alias("daily_verified_pct"),
            )
        )

        # Step 2: Apply rolling windows
        df_windowed = df_base.withColumn(
            "rolling_90d_sentiment",
            F.round(F.avg("daily_avg_sentiment").over(window_90d), 4),
        ).withColumn(
            "review_velocity_30d",
            F.sum("daily_reviews").over(window_30d),
        )

        # Step 3: Aggregate to ASIN level (latest snapshot per product).
        # max_by picks the value from the most recent review_date; last()
        # after a groupBy has no guaranteed row order.
        df_asin = df_windowed.groupBy("asin", "product_title", "product_category").agg(
            F.sum("daily_reviews").alias("total_reviews"),
            F.round(F.avg("daily_avg_rating"), 3).alias("avg_rating"),
            F.round(F.avg("daily_avg_sentiment"), 4).alias("avg_sentiment"),
            F.round(F.max_by("rolling_90d_sentiment", "review_date"), 4).alias(
                "rolling_90d_sentiment"
            ),
            F.round(F.max_by("review_velocity_30d", "review_date"), 0).alias(
                "review_velocity_30d"
            ),
            F.round(F.avg("daily_verified_pct"), 4).alias("verified_pct"),
        )

        # Step 4: Composite Health Score
        # Weighted formula:  40% rolling sentiment + 30% avg_rating (normalised)
        #                  + 20% verified_pct + 10% velocity (log-normalised)
        df_health = (
            df_asin.withColumn(
                "rating_norm",
                (F.col("avg_rating") - 1.0) / 4.0,
            )
            .withColumn(
                "velocity_norm",
                F.log1p(F.col("review_velocity_30d")) / F.log1p(F.lit(1000)),
            )
            .withColumn(
                "composite_health_score",
                F.round(
                    0.40 * F.col("rolling_90d_sentiment")
                    + 0.30 * F.col("rating_norm")
                    + 0.20 * F.col("verified_pct")
                    + 0.10 * F.col("velocity_norm"),
                    4,
                ),
            )
            .drop("rating_norm", "velocity_norm")
            .orderBy(F.col("composite_health_score").desc())
        )

        return df_health
