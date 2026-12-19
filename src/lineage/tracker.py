"""
src/lineage/tracker.py
======================
Data Lineage Tracker for the VoC Pipeline.

Senior Pattern: Automated Data Lineage Recording.

Every time data flows from one Medallion layer to the next,
this tracker records an edge in a lineage graph:

    Bronze → Silver → Gold_Sentiment
                    → Gold_Product_Health

The lineage table can be consumed by:
  - Microsoft Purview (auto-discovered via Delta Lake integration)
  - OpenLineage / Marquez for visual lineage graphs
  - Custom audit queries: "show me all Gold tables derived from
    source file X.parquet, ingested in batch abc123"

Every lineage record includes:
  - source_table / source_path
  - target_table / target_path
  - transformation_class (the Python class that performed it)
  - batch_id (links to audit.job_run_log)
  - record_count_in / record_count_out (data volume at each hop)
  - run_timestamp

Usage in notebook:
    lineage = LineageTracker(spark, config, batch_id)
    lineage.record_hop(
        source="bronze/amazon_reviews",
        target="silver/amazon_reviews_cleaned",
        transform_class="SilverTransformer",
        count_in=1_050_000,
        count_out=1_002_000,
    )
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from src.utils.catalog import register_existing_delta_table

logger = logging.getLogger("VoC.Lineage")

_LINEAGE_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), nullable=False),
        StructField("pipeline_name", StringType(), nullable=True),
        StructField("pipeline_version", StringType(), nullable=True),
        StructField("source_path", StringType(), nullable=False),
        StructField("target_path", StringType(), nullable=False),
        StructField("transformation_class", StringType(), nullable=True),
        StructField("record_count_in", LongType(), nullable=True),
        StructField("record_count_out", LongType(), nullable=True),
        StructField("records_quarantined", LongType(), nullable=True),
        StructField("run_timestamp", StringType(), nullable=False),
        StructField("environment", StringType(), nullable=True),
    ]
)


class LineageTracker:
    """
    Records data lineage hops to a persistent Delta table.

    Args:
        spark    : Active SparkSession.
        config   : Full pipeline config dict.
        batch_id : UUID for this pipeline run.
    """

    def __init__(self, spark: SparkSession, config: dict, batch_id: str) -> None:
        self.spark = spark
        self.config = config
        self.batch_id = batch_id
        self.lineage_table = config["audit"]["lineage_table"]
        self.pipeline_name = config["pipeline"]["name"]
        self.pipeline_version = config["pipeline"]["version"]
        self.environment = config["pipeline"].get("environment", "unknown")
        self._ensure_lineage_table()

    def record_hop(
        self,
        source: str,
        target: str,
        transform_class: str,
        count_in: int,
        count_out: int,
        records_quarantined: int = 0,
    ) -> None:
        """
        Record a single lineage hop (one Medallion layer transition).

        Args:
            source              : Source table/path name.
            target              : Target table/path name.
            transform_class     : Python class that performed the transform.
            count_in            : Records entering the transformation.
            count_out           : Records exiting the transformation.
            records_quarantined : Records diverted to quarantine table.
        """
        now_utc = datetime.now(UTC).isoformat()

        row = [
            (
                self.batch_id,
                self.pipeline_name,
                self.pipeline_version,
                source,
                target,
                transform_class,
                count_in,
                count_out,
                records_quarantined,
                now_utc,
                self.environment,
            )
        ]

        try:
            lineage_df = self.spark.createDataFrame(row, schema=_LINEAGE_SCHEMA)
            (
                lineage_df.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .saveAsTable(self.lineage_table)
            )
            logger.info(
                "🔗  LINEAGE | %s → %s | in=%s | out=%s | quarantine=%s",
                source,
                target,
                f"{count_in:,}",
                f"{count_out:,}",
                f"{records_quarantined:,}",
            )
        except Exception as exc:  # noqa: BLE001  # pragma: no cover
            logger.warning("Lineage write failed (non-fatal): %s", exc)

    def _ensure_lineage_table(self) -> None:
        """Create the audit database and lineage table if they don't exist."""
        try:
            db = self.lineage_table.split(".")[0]
            self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
            register_existing_delta_table(self.spark, self.lineage_table)
        except Exception as exc:  # noqa: BLE001  # pragma: no cover
            logger.warning("Could not create lineage database: %s", exc)
