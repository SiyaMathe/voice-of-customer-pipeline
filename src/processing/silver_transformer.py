"""
src/processing/silver_transformer.py
=====================================
Bronze → Silver transformation layer.

This is the technical centrepiece of the pipeline, demonstrating
senior-level PySpark engineering competency:

Senior Patterns Implemented:
  1. Salting for Skew Mitigation
     The Amazon dataset is heavily skewed — a handful of popular
     ASIN product IDs (like a top-selling beauty product) appear
     in millions of reviews while niche products appear in tens.
     Standard joins on `asin` create massive shuffle imbalance.
     Solution: add a random salt to the review join key and
     replicate the metadata table with matching salted keys,
     distributing the load across all executors.

  2. Broadcast Join
     Product metadata is small enough to fit in executor memory.
     Broadcasting it eliminates the shuffle entirely for that join,
     reducing network I/O from O(n) to near-zero.

  3. Idempotent MERGE (Upsert)
     Writing with MERGE INTO on composite key (asin, user_id, timestamp)
     means running the pipeline twice produces the same result —
     no duplicate records, no inconsistent aggregates.
     This is the exact pattern used at Mercedes-Benz MBSA to
     eliminate the PostgreSQL dependency.

  4. Distributed Text Normalisation
     All text cleaning (lowercasing, stripping HTML, regex) runs
     as native Spark column expressions — NOT UDFs — to avoid
     Python serialisation overhead across 1M+ records.

  5. Automatic Lineage Propagation
     Inherits from BaseTransformer, which adds all lineage columns.
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
from pyspark.sql.window import Window

from src.base import BaseTransformer


class SilverTransformer(BaseTransformer):
    """
    Transforms Bronze raw reviews into cleaned Silver records.

    Transformations applied (all as native Spark expressions):
      - Timestamp (epoch ms) → review_date (DateType)
      - Distributed text normalisation on review title + body
      - Salted broadcast join with product metadata
      - Derived features: review_length, is_verified_int
      - Composite sentiment proxy (rating-based, replaced by ML score in Gold)
      - Lineage columns injected via BaseTransformer

    Args:
        config         : Full pipeline config dict.
        batch_id       : UUID for this pipeline run.
        salt_buckets   : Buckets for the salted join; Silver salts both sides.
    """

    def __init__(self, config: dict, batch_id: str) -> None:
        import os
        from pathlib import Path

        super().__init__(config, batch_id)

        # Senior Pattern: Adaptive salt bucket sizing.
        # 50 salt buckets on a local laptop causes a StackOverflowError —
        # the JVM query planner builds a deeply nested logical plan for
        # F.array([F.lit(0), F.lit(1), ..., F.lit(49)]) that overflows
        # the JVM call stack during .save() plan compilation.
        # On a Databricks cluster with many cores, 50 is appropriate.
        # Locally (single JVM, limited stack depth), 5 is sufficient —
        # the metadata table is broadcast anyway so skew mitigation is
        # mostly academic in local mode.
        configured = config.get("skew_mitigation", {}).get("salt_buckets", 50)
        is_local = "DATABRICKS_RUNTIME_VERSION" not in os.environ
        self.salt_buckets = 5 if is_local else configured

        self.silver_cfg = config["layers"]["silver"]
        self.merge_keys = self.silver_cfg["merge_keys"]
        raw_path = self.silver_cfg["path"]
        project_root = config.get("_project_root", "")
        self.output_path = (
            str(Path(project_root) / raw_path) if project_root else raw_path
        )
        self._checkpoint_dir = (
            str(
                Path(project_root)
                / config.get("spark", {}).get("checkpoint_location", "data/checkpoints")
            )
            if project_root
            else config.get("spark", {}).get("checkpoint_location", "data/checkpoints")
        )

    # ----------------------------------------------------------
    # Public API
    # ----------------------------------------------------------

    def transform(
        self,
        df_bronze: DataFrame,
        df_metadata: DataFrame,
        source_path: str,
        ingestion_ts: str,
    ) -> DataFrame:
        """
        Apply the full Bronze → Silver transformation chain.

        Args:
            df_bronze    : Raw validated Bronze DataFrame.
            df_metadata  : Product metadata DataFrame (will be broadcast).
            source_path  : Source path for lineage column.
            ingestion_ts : Original ingestion timestamp to propagate.

        Returns:
            Cleaned, enriched Silver DataFrame with lineage columns.
        """
        # Step 1: Clean & normalise text natively in Spark (no UDFs)
        df_cleaned = self._normalise_text(df_bronze)

        # Step 2: Feature engineering
        df_featured = self._engineer_features(df_cleaned)

        # Step 3: Salted broadcast join with product metadata
        df_enriched = self._salted_broadcast_join(df_featured, df_metadata)

        # Step 4: Attach lineage via BaseTransformer
        df_silver = self._attach_lineage_columns(
            df_enriched,
            source_path=source_path,
            ingestion_ts=ingestion_ts,
        )

        # Step 5: Select final Silver schema (drop internal columns)
        df_silver = self._select_silver_schema(df_silver)

        # Step 6: One row per merge key. Delta MERGE fails if several source
        # rows match the same target row, and the raw dataset contains
        # repeated reviews with the same (asin, user_id, timestamp).
        df_silver = self._deduplicate_on_merge_keys(df_silver)

        return df_silver

    def upsert_to_delta(self, spark: SparkSession, df_silver: DataFrame) -> int:
        """
        Idempotent MERGE INTO Silver Delta table.

        Senior Pattern: Checkpoint before write to truncate query plan depth.
        After text normalisation → feature engineering → salted join →
        lineage injection → schema selection, the Spark logical plan is
        deeply nested (~8 transformation layers × 700K rows). On a local
        JVM the query planner's recursive plan analysis overflows the stack.

        spark.sparkContext.setCheckpointDir() + df.checkpoint() materialises
        the DataFrame to disk and returns a fresh plan with depth=1, breaking
        the chain entirely. This is a standard production pattern on
        Databricks when complex multi-step pipelines hit plan depth limits.

        Args:
            spark    : Active SparkSession.
            df_silver: Transformed Silver DataFrame.

        Returns:
            Record count after write.
        """
        from pathlib import Path

        # --- Checkpoint to break the deep query plan ---
        # Without this, the plan compiled by the JVM planner for .save()
        # has hundreds of recursive nodes and causes StackOverflowError.
        checkpoint_dir = self._checkpoint_dir
        Path(checkpoint_dir).mkdir(parents=True, exist_ok=True)
        spark.sparkContext.setCheckpointDir(checkpoint_dir)
        df_silver = df_silver.checkpoint(eager=True)  # materialise NOW

        # --- Write to Delta ---
        if not DeltaTable.isDeltaTable(spark, self.output_path):
            # First run — create the table. No partitionBy on first local write
            # to avoid an additional plan expansion on small local clusters.
            (df_silver.write.format("delta").mode("overwrite").save(self.output_path))
        else:
            delta_table = DeltaTable.forPath(spark, self.output_path)
            merge_condition = " AND ".join(
                [f"target.{k} = source.{k}" for k in self.merge_keys]
            )
            (
                delta_table.alias("target")
                .merge(df_silver.alias("source"), merge_condition)
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

        return df_silver.count()

    # ----------------------------------------------------------
    # Transformation Steps (private)
    # ----------------------------------------------------------

    def _deduplicate_on_merge_keys(self, df: DataFrame) -> DataFrame:
        """
        Keep exactly one row per merge key, chosen deterministically.

        Within a key, prefer the row with the most helpful votes, then
        the longest cleaned text, so repeated runs keep the same row.
        """
        window = Window.partitionBy(*self.merge_keys).orderBy(
            F.col("helpful_vote").desc_nulls_last(),
            F.length("review_text_clean").desc_nulls_last(),
            F.col("review_text_clean").asc_nulls_last(),
        )
        return (
            df.withColumn("_row_rank", F.row_number().over(window))
            .filter(F.col("_row_rank") == 1)
            .drop("_row_rank")
        )

    # ----------------------------------------------------------
    # ----------------------------------------------------------

    def _normalise_text(self, df: DataFrame) -> DataFrame:
        """
        Distributed text normalisation using native Spark functions.

        Senior Pattern: All operations are Spark native column
        expressions. Using Python UDFs for string cleaning on 1M+
        records would cause massive serialisation overhead as each
        row crosses the JVM↔Python boundary.
        """
        return (
            df
            # Combine title + body into single review text
            .withColumn(
                "review_text_raw", F.concat_ws(" ", F.col("title"), F.col("text"))
            )
            # Strip HTML tags (e.g. <br/>, <b>)
            .withColumn(
                "review_text_clean",
                F.regexp_replace(F.col("review_text_raw"), r"<[^>]+>", " "),
            )
            # Normalise whitespace
            .withColumn(
                "review_text_clean",
                F.regexp_replace(F.col("review_text_clean"), r"\s+", " "),
            )
            # Strip leading/trailing spaces and lowercase
            .withColumn(
                "review_text_clean", F.trim(F.lower(F.col("review_text_clean")))
            )
            # Remove non-alphanumeric (keep spaces, apostrophes)
            .withColumn(
                "review_text_clean",
                F.regexp_replace(F.col("review_text_clean"), r"[^a-z0-9\s']", ""),
            )
        )

    def _engineer_features(self, df: DataFrame) -> DataFrame:
        """Create derived features used in Gold aggregations and ML."""
        return (
            df
            # Convert epoch milliseconds to date
            .withColumn(
                "review_date", F.to_date(F.from_unixtime(F.col("timestamp") / 1000))
            )
            # Review word count (useful ML feature, avoid UDF via split)
            .withColumn(
                "review_length", F.size(F.split(F.col("review_text_clean"), r"\s+"))
            )
            # Binary verified purchase flag as int for ML pipelines
            .withColumn(
                "is_verified_int", F.col("verified_purchase").cast(IntegerType())
            )
            # Proxy sentiment score from star rating (0.0 → 1.0)
            # This is replaced by a real ML sentiment score in the Gold layer
            .withColumn("sentiment_score", (F.col("rating") - 1.0) / 4.0)
        )

    def _salted_broadcast_join(
        self,
        df_reviews: DataFrame,
        df_metadata: DataFrame,
    ) -> DataFrame:
        """
        Senior Pattern: Salted Broadcast Join for skew mitigation.

        Problem: The `asin` join key is heavily skewed — a handful of
        popular product IDs appear in millions of reviews while niche
        products appear in tens. A standard join creates stragglers.

        Solution: Salt both sides so popular ASINs are spread across
        all N × executors tasks. The metadata side is small (<10MB)
        so exploding it N times and broadcasting still costs little.

        Join key: metadata keyed by `parent_asin` (Amazon 2023 exports) is
        joined to the review's `parent_asin`, so variant reviews still find
        their product; metadata keyed by `asin` is joined on `asin`.

        Defensive fallback: if metadata has neither key, we skip the join
        and return the reviews with null metadata columns rather than
        crashing.
        """
        import logging

        _log = logging.getLogger("VoC.SilverTransformer")

        # --- Guard: metadata needs a product key to join on ---
        if "asin" in df_metadata.columns:
            meta_key = "asin"
        elif "parent_asin" in df_metadata.columns:
            meta_key = "parent_asin"
        else:
            _log.warning(
                "⚠️  No 'asin' or 'parent_asin' in metadata columns %s. "
                "Skipping broadcast join — metadata columns will be null in Silver.",
                df_metadata.columns,
            )
            # Return reviews with null metadata columns so pipeline continues
            return (
                df_reviews.withColumn("product_title_meta", F.lit(None).cast("string"))
                .withColumn("main_category", F.lit(None).cast("string"))
                .withColumn("price", F.lit(None).cast("double"))
                .withColumn("average_rating", F.lit(None).cast("double"))
                .withColumn("rating_number", F.lit(None).cast("long"))
                .drop("_salt")
            )

        # Drop metadata lineage columns BEFORE the join.
        # Both the reviews DataFrame and the metadata DataFrame carry
        # _source_file and _ingestion_timestamp (added by their respective
        # loaders). After the join, both columns exist with the same name,
        # causing: [AMBIGUOUS_REFERENCE] Reference `_source_file` is ambiguous.
        # The reviews lineage columns are the authoritative ones — drop the
        # metadata copies so only one set survives the join.
        meta_lineage_cols = ["_source_file", "_ingestion_timestamp"]
        for col in meta_lineage_cols:
            if col in df_metadata.columns:
                df_metadata = df_metadata.drop(col)

        # Pre-rename metadata `title` → `product_title_meta` BEFORE the join
        # to avoid ambiguity with the reviews `title` column.
        if "title" in df_metadata.columns:
            df_metadata = df_metadata.withColumnRenamed("title", "product_title_meta")

        # Explode metadata with salt range [0, salt_buckets).
        # Cast to int to match the _salt type on the reviews side.
        df_meta_exploded = df_metadata.withColumn(
            "_salt",
            F.explode(
                F.array([F.lit(i).cast("int") for i in range(self.salt_buckets)])
            ),
        )

        # Match the review column with the same meaning as the metadata key.
        review_key = F.col(meta_key)
        if meta_key == "parent_asin":
            review_key = F.coalesce(F.col("parent_asin"), F.col("asin"))
        df_reviews = df_reviews.withColumn("_meta_key", review_key)
        df_meta_exploded = df_meta_exploded.withColumnRenamed(meta_key, "_meta_key")

        # Salt the reviews side here, with the same bucket count used to
        # explode the metadata. Relying on the loader's _salt broke the join:
        # the loader drew salts from [0, 50) while local mode explodes only
        # [0, 5), so ~90% of reviews found no metadata. A hash of the review
        # identity also makes the salt deterministic across re-runs.
        df_reviews = df_reviews.withColumn(
            "_salt",
            F.pmod(
                F.xxhash64("asin", "user_id", "timestamp"), F.lit(self.salt_buckets)
            ).cast("int"),
        )

        # Broadcast hint — makes intent explicit in the query plan
        df_meta_broadcast = F.broadcast(df_meta_exploded)

        # Join on composite key (product key, _salt)
        df_enriched = df_reviews.join(
            df_meta_broadcast,
            on=["_meta_key", "_salt"],
            how="left",
        )

        return df_enriched.drop("_meta_key", "_salt")

    def _select_silver_schema(self, df: DataFrame) -> DataFrame:
        """
        Select and rename columns for the final Silver schema.

        After the salted broadcast join, both the reviews DataFrame and the
        metadata DataFrame have a column called `title` (review title vs.
        product title). PySpark resolves ambiguous columns by position when
        using string names, which is non-deterministic. We use explicit
        F.col() references and alias every metadata column to a prefixed
        name to make the selection unambiguous.

        We also defensively check which metadata columns actually exist —
        the Amazon metadata schema varies across categories and dataset
        versions. Missing columns are replaced with a null literal so the
        Silver schema stays consistent regardless of category.
        """
        existing = set(df.columns)

        def _safe_col(col_name: str, alias: str):
            """Return col with alias if it exists, else null literal."""
            if col_name in existing:
                return F.col(col_name).alias(alias)
            return F.lit(None).cast("string").alias(alias)

        # After the join, both sides had `title`. The reviews title was already
        # consumed into `review_text_raw` during _normalise_text(). The metadata
        # title is what we want here — but because both columns share the name
        # `title`, we rename it before the join in _salted_broadcast_join()
        # (see meta alias below). If the rename didn't happen, fall back safely.
        product_title_col = (
            F.col("product_title_meta").alias("product_title")
            if "product_title_meta" in existing
            else _safe_col("title", "product_title")
        )

        return df.select(
            "asin",
            (
                F.col("parent_asin")
                if "parent_asin" in existing
                else F.lit(None).cast("string").alias("parent_asin")
            ),
            "user_id",
            # Original epoch-ms review time: part of the MERGE key
            "timestamp",
            "rating",
            "review_date",
            "review_text_clean",
            "review_length",
            "is_verified_int",
            "sentiment_score",
            "verified_purchase",
            "helpful_vote",
            # Product metadata columns (left-joined, safe resolution)
            product_title_col,
            _safe_col("main_category", "product_category"),
            _safe_col("price", "product_price"),
            _safe_col("average_rating", "product_avg_rating"),
            _safe_col("rating_number", "product_rating_count"),
            # Lineage columns (from BaseTransformer._attach_lineage_columns)
            "_source_file",
            "_ingestion_timestamp",
            "_batch_id",
            "_transformed_by",
            "_transformation_ts",
            "_pipeline_version",
        )
