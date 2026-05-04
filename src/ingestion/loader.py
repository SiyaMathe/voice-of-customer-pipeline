"""
src/ingestion/loader.py
=======================
Concrete data loaders for the VoC pipeline.

Implements the BaseLoader interface from src/base.py.

Classes:
    AmazonReviewsLoader   — Loads 1M+ Amazon review Parquet files.
    ProductMetadataLoader — Loads product metadata for broadcast join.

Senior Patterns Implemented:
  1. Schema-Resilient Loading — Read without an enforced schema first,
     then cast columns to the expected types. This handles the real-world
     Amazon Reviews 2023 dataset where `rating` is stored as INT64 in
     Parquet but logically represents a double (1.0–5.0). Enforcing
     DoubleType at read time causes a vectorised reader type-mismatch
     error; casting post-read is the correct production pattern.
  2. Column Sanitisation — The product metadata dataset contains column
     names with spaces (e.g. "assembly required"). These are renamed to
     snake_case on load so they are safe for Spark SQL expressions,
     Delta Lake writes, and downstream joins.
  3. Schema Enforcement — After loading and casting, incoming data is
     validated against the quality contract in pipeline_config.yaml.
     Violating rows are diverted to a quarantine table, not dropped silently.
  4. Lineage Attachment — _source_file and _ingestion_timestamp are
     added at ingestion time and propagated through all layers.
  5. Salting Stub — a _salt column is added to enable skew mitigation
     in the Silver join (see processing/silver_transformer.py).
"""

from __future__ import annotations
from pathlib import Path

import re
from datetime import datetime, timezone
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.base import BaseLoader
from src.utils.config_loader import ConfigLoader


# ==============================================================
# Column name sanitiser (fixes Issue 2 — spaces in metadata cols)
# ==============================================================

def _sanitise_column_names(df: DataFrame) -> DataFrame:
    """
    Rename all DataFrame columns to safe snake_case identifiers.

    The Amazon product metadata Parquet file contains column names
    with spaces (e.g. "assembly required", "item weight") which cause
    AnalysisException when used in withColumn(), Delta writes, or SQL.

    Strategy: replace any non-alphanumeric character with an underscore,
    collapse multiple underscores, and strip leading/trailing underscores.
    This is idempotent — already-clean names are unchanged.

    Example:
        "assembly required" → "assembly_required"
        "item  weight"      → "item_weight"
        "price"             → "price"
    """
    clean_columns = []
    seen: dict[str, int] = {}

    for col_name in df.columns:
        # Replace non-alphanumeric characters with underscores
        clean = re.sub(r"[^a-zA-Z0-9]+", "_", col_name).strip("_").lower()
        # De-duplicate: if "price" appears twice, second becomes "price_1"
        if clean in seen:
            seen[clean] += 1
            clean = f"{clean}_{seen[clean]}"
        else:
            seen[clean] = 0
        clean_columns.append(clean)

    return df.toDF(*clean_columns)


# ==============================================================
# Amazon Reviews Loader
# ==============================================================

class AmazonReviewsLoader(BaseLoader):
    """
    Loads the McAuley-Lab Amazon Reviews 2023 dataset.

    Dataset: https://amazon-reviews-2023.github.io/
    Size:    ~34M reviews total; Beauty category ~1.2M records.
    Format:  Parquet (downloaded via HuggingFace datasets or direct link).

    Data Acquisition (run once before first pipeline execution):
        See docs/data_acquisition.md for download instructions.
        The Beauty category parquet file should be placed at:
        data/raw/amazon_reviews/All_Beauty.parquet

    Args:
        config       : Full pipeline config dict.
        source_key   : Key in config["sources"] (default: "amazon_reviews").
        salt_buckets : Number of salt buckets for skew mitigation.
    """

    def __init__(
        self,
        config: dict,
        source_key: str = "amazon_reviews",
        salt_buckets: Optional[int] = None,
    ) -> None:
        super().__init__(config, source_key)
        self.salt_buckets = (
            salt_buckets
            or config.get("skew_mitigation", {}).get("salt_buckets", 50)
        )
        self._ingestion_ts = datetime.now(timezone.utc).isoformat()

    def load(self, spark: SparkSession) -> DataFrame:
        """
        Load Amazon Reviews from Parquet with schema-resilient reading.

        Senior Pattern — Schema-Resilient Load + Post-Read Cast:
        The Amazon Reviews 2023 dataset stores `rating` as INT64 in
        Parquet but logically it is a float (1.0–5.0). Enforcing
        DoubleType via .schema() at read time triggers a vectorised
        reader type-mismatch error:
            "Parquet column cannot be converted: [rating] Expected: double, Found: INT64"

        The correct production approach is to:
          1. Read with schema inference (let Spark accept INT64 as-is).
          2. Explicitly cast `rating` to DoubleType post-read.
          3. Apply the quality/validity filter after casting.

        This is the same pattern used when consuming data from external
        systems (Kafka, JDBC, APIs) where you cannot guarantee the physical
        storage type matches your logical contract.

        Returns:
            valid_df : Schema-valid rows with lineage columns.
        """
        source_path = self._resolve_path()

        # --- Read schema-inferred (avoids INT64 → double vectorised reader conflict) ---
        df_raw = spark.read.parquet(source_path)

        # --- Post-read type normalisation ---
        # Cast rating from INT64 → double so all downstream logic
        # (sentiment_score formula, quality gate between checks) works correctly.
        if "rating" in df_raw.columns:
            df_raw = df_raw.withColumn("rating", F.col("rating").cast("double"))

        # Normalise timestamp to epoch milliseconds (long).
        # The Amazon Reviews 2023 dataset stores `timestamp` as TIMESTAMP_NTZ
        # (timezone-naive timestamp type), not a numeric long. You cannot
        # directly cast TIMESTAMP_NTZ → BIGINT in Spark — it raises:
        #   "cannot cast TIMESTAMP_NTZ to BIGINT"
        # Instead, use unix_timestamp() which extracts epoch seconds from any
        # timestamp type, then multiply by 1000 to get milliseconds. This
        # keeps the downstream silver_transformer.py logic consistent:
        #   F.from_unixtime(F.col("timestamp") / 1000) → review_date
        if "timestamp" in df_raw.columns:
            ts_type = str(dict(df_raw.dtypes).get("timestamp", ""))
            if "timestamp" in ts_type.lower():
                # TIMESTAMP_NTZ or TIMESTAMP → convert to epoch milliseconds
                df_raw = df_raw.withColumn(
                    "timestamp",
                    (F.unix_timestamp(F.col("timestamp")) * 1000).cast("long"),
                )
            else:
                # Already numeric (INT64/LONG) — just cast to long
                df_raw = df_raw.withColumn(
                    "timestamp", F.col("timestamp").cast("long")
                )

        # Cast verified_purchase to boolean if stored as string "true"/"false"
        if "verified_purchase" in df_raw.columns:
            df_raw = df_raw.withColumn(
                "verified_purchase",
                F.col("verified_purchase").cast("boolean"),
            )

        # --- Schema validation + quarantine routing ---
        valid_df, quarantine_df = self.validate_schema(df_raw)

        # --- Write quarantine records to audit table ---
        if quarantine_df is not None:
            self._write_quarantine(spark, quarantine_df, source_path)

        # --- Attach lineage columns ---
        valid_df = self._attach_lineage(valid_df, source_path)

        # --- Add salt column for skew mitigation in joins ---
        valid_df = valid_df.withColumn(
            "_salt",
            (F.rand() * self.salt_buckets).cast("int")
        )

        return valid_df

    def validate_schema(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        """
        Enforce schema contract from pipeline_config.yaml.

        Strategy:
          - NULL check on non-nullable required columns
          - Type mismatch detection (rating out of range used as proxy)
          - Rows failing ANY check → quarantine DataFrame

        Returns:
            (valid_df, quarantine_df)
        """
        contract = self._get_schema_contract()
        if not contract or not contract.get("quarantine_on_violation", True):
            return df, None

        # Build a composite validity flag
        validity_expr = (
            F.col("asin").isNotNull()
            & F.col("user_id").isNotNull()
            & F.col("timestamp").isNotNull()
            & F.col("text").isNotNull()
            & F.col("rating").isNotNull()
            & F.col("rating").between(1.0, 5.0)
        )

        valid_df     = df.filter(validity_expr)
        quarantine_df = df.filter(~validity_expr)

        return valid_df, quarantine_df

    # ----------------------------------------------------------
    # Internal helpers
    # ----------------------------------------------------------

    def _resolve_path(self) -> str:
        """
        Resolve the source data path.
        Uses remote path on Databricks, otherwise resolves the local_path
        relative to the project root (injected by ConfigLoader.load()).
        This ensures the path works whether the notebook runs from
        notebooks/ or from the project root.
        """
        if ConfigLoader.is_databricks():
            return self.source_config["remote_path"]
        project_root = self.config.get("_project_root", "")
        local = self.source_config["local_path"]
        return str(Path(project_root) / local) if project_root else local

    def _attach_lineage(self, df: DataFrame, source_path: str) -> DataFrame:
        """Add ingestion-time lineage columns."""
        return (
            df
            .withColumn("_source_file",
                        F.input_file_name())           # exact file path per row
            .withColumn("_ingestion_timestamp",
                        F.lit(self._ingestion_ts))
        )

    def _write_quarantine(
        self,
        spark: SparkSession,
        quarantine_df: DataFrame,
        source_path: str,
    ) -> None:
        """
        Persist quarantine records to the audit Delta table.
        Non-fatal: a write failure here will NOT halt the pipeline.
        """
        quarantine_table = self.config["audit"]["quarantine_table"]
        try:
            count = quarantine_df.count()
            if count > 0:
                (
                    quarantine_df
                    .withColumn("_quarantine_reason", F.lit("schema_violation"))
                    .withColumn("_quarantine_ts",
                                F.lit(datetime.now(timezone.utc).isoformat()))
                    .withColumn("_source_path", F.lit(source_path))
                    .write
                    .format("delta")
                    .mode("append")
                    .option("mergeSchema", "true")
                    .saveAsTable(quarantine_table)
                )
                import logging
                logging.getLogger("VoC.Loader").warning(
                    "⚠️  %d records quarantined from '%s' → %s",
                    count, source_path, quarantine_table,
                )
        except Exception as exc:   # pragma: no cover
            import logging
            logging.getLogger("VoC.Loader").warning(
                "Quarantine write failed (non-fatal): %s", exc
            )


# ==============================================================
# Product Metadata Loader (for Broadcast Join in Silver)
# ==============================================================

class ProductMetadataLoader(BaseLoader):
    """
    Loads product metadata for broadcast join enrichment.

    Senior Pattern: This dataset is small enough to fit in memory
    on each Spark executor. By broadcasting it, we completely
    eliminate the shuffle that would occur in a standard join
    against the 1M+ review dataset.

    Dataset: Amazon Product Metadata 2023 (same source as reviews).
    Typical size per category: < 10MB — well within broadcast threshold.
    """

    def __init__(self, config: dict) -> None:
        super().__init__(config, source_key="product_metadata")

    def load(self, spark: SparkSession) -> DataFrame:
        """
        Load product metadata with duplicate-column-safe reading.

        Root cause of the AnalysisException:
            The Amazon metadata Parquet file physically contains duplicate
            column names (e.g. two columns both named "assembly required").
            Spark's JVM Parquet reader enforces unique column names at scan
            time — it raises [COLUMN_ALREADY_EXISTS] before we can even call
            _sanitise_column_names(), because the error fires inside
            spark.read.parquet() itself.

        Fix — Pandas bridge pattern:
            pandas' pyarrow-backed Parquet reader does NOT enforce unique
            column names. It reads the file as-is, with duplicates intact.
            We then:
              1. De-duplicate column names in pandas (suffix _1, _2, ...)
              2. Sanitise to snake_case
              3. Select only the columns the pipeline needs
              4. Convert to Spark DataFrame

            This is the standard production workaround when consuming
            third-party Parquet files with non-standard schemas. The metadata
            table is small (<10MB), so the pandas read is negligible in cost.
            On Databricks/ADLS, replace the local path with an ADLS download
            or use spark.read with the 'spark.sql.caseSensitive' workaround.

        Returns:
            DataFrame with sanitised columns + lineage metadata.
        """
        import pandas as pd
        import logging
        _log = logging.getLogger("VoC.MetadataLoader")

        if ConfigLoader.is_databricks():
            source_path = self.source_config["remote_path"]
        else:
            project_root = self.config.get("_project_root", "")
            local = self.source_config["local_path"]
            source_path = str(Path(project_root) / local) if project_root else local

        # --- Step 1: Read via pandas (bypasses Spark duplicate-column rejection) ---
        try:
            pdf = pd.read_parquet(source_path)
        except Exception as exc:
            raise RuntimeError(
                f"Failed to read product metadata from '{source_path}': {exc}\n"
                f"Ensure the file exists. See docs/data_acquisition.md."
            ) from exc

        # --- Step 2: De-duplicate column names in pandas ---
        # pandas.read_parquet can return duplicate column names from a
        # Parquet file that has them. Rename duplicates with a numeric suffix.
        seen: dict[str, int] = {}
        new_cols = []
        for col in pdf.columns:
            if col in seen:
                seen[col] += 1
                new_cols.append(f"{col}_{seen[col]}")
            else:
                seen[col] = 0
                new_cols.append(col)
        pdf.columns = new_cols

        # --- Step 3: Sanitise to snake_case AFTER de-duplication ---
        import re
        pdf.columns = [
            re.sub(r"[^a-zA-Z0-9]+", "_", c).strip("_").lower()
            for c in pdf.columns
        ]

        # Log actual columns so schema surprises are visible in the audit log
        _log.info("Metadata raw columns after sanitise: %s", list(pdf.columns))

        # --- Step 4: Keep only the columns the pipeline actually uses ---
        # The Amazon 2023 metadata uses "parent_asin" as the primary product
        # identifier in some category exports. We accept either "asin" or
        # "parent_asin" as the join key and normalise it to "asin" so the
        # downstream Silver join on ["asin", "_salt"] always works.
        keep = ["asin", "parent_asin", "title", "main_category", "price",
                "average_rating", "rating_number"]
        available = [c for c in keep if c in pdf.columns]
        missing   = [c for c in keep if c not in pdf.columns]
        if missing:
            _log.warning(
                "Metadata columns not found (will be null in Silver): %s", missing
            )
        pdf = pdf[available].copy()

        # Normalise join key: if only parent_asin present, rename → asin
        if "asin" not in pdf.columns and "parent_asin" in pdf.columns:
            _log.warning(
                "'asin' not found in metadata — using 'parent_asin' as join key."
            )
            pdf = pdf.rename(columns={"parent_asin": "asin"})
        elif "asin" in pdf.columns and "parent_asin" in pdf.columns:
            # Both present — drop parent_asin to avoid column duplication in join
            pdf = pdf.drop(columns=["parent_asin"])

        # --- Step 5: Convert to Spark DataFrame ---
        # Explicitly cast price to float — it is often stored as object/string
        # in the Amazon metadata (some entries have "$12.99" etc.).
        if "price" in pdf.columns:
            pdf["price"] = pd.to_numeric(pdf["price"], errors="coerce")

        df = spark.createDataFrame(pdf)

        _log.info(
            "📦  Metadata loaded: %d rows × %d columns from '%s'",
            len(pdf), len(pdf.columns), source_path,
        )

        return (
            df
            .withColumn("_source_file", F.lit(source_path))
            .withColumn(
                "_ingestion_timestamp",
                F.lit(datetime.now(timezone.utc).isoformat()),
            )
        )

    def validate_schema(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        """Product metadata has no strict contract — pass through."""
        return df, None
