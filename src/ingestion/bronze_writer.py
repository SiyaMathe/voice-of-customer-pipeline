"""
src/ingestion/bronze_writer.py
==============================
Writes raw, immutable data to the Bronze Delta layer.

Senior Patterns:
  - Bronze is ALWAYS append-only. We never overwrite raw data.
    This is the audit foundation: if something goes wrong in
    Silver or Gold, you can always replay from Bronze.
  - Partition strategy: partition by ingest_date so compaction
    and time-travel queries remain efficient.
  - Schema evolution is ALLOWED at Bronze (new source columns
    are captured automatically).
"""

from __future__ import annotations

from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.utils.config_loader import ConfigLoader


class BronzeWriter:
    """
    Writes a validated, lineage-enriched DataFrame to the
    Bronze (raw) layer of the Delta Lakehouse.

    Usage:
        writer = BronzeWriter(config, batch_id)
        writer.write(spark, df_valid)
    """

    def __init__(self, config: dict, batch_id: str) -> None:
        from pathlib import Path
        self.config = config
        self.batch_id = batch_id
        self.layer_config = config["layers"]["bronze"]
        raw_path = self.layer_config["path"]
        project_root = config.get("_project_root", "")
        self.output_path = str(Path(project_root) / raw_path) if project_root else raw_path

    def write(self, spark: SparkSession, df: DataFrame) -> int:
        """
        Append raw records to the Bronze Delta table.

        Adds a _batch_id column and partitions by ingest_date
        so that compaction and time-travel queries stay efficient
        even as the table grows beyond 100M records.

        Args:
            spark : Active SparkSession.
            df    : Validated DataFrame from AmazonReviewsLoader.

        Returns:
            record_count : Number of records written.
        """
        df_bronze = (
            df
            .withColumn("_batch_id", F.lit(self.batch_id))
            .withColumn(
                "ingest_date",
                F.to_date(F.lit(datetime.now(timezone.utc).date().isoformat()))
            )
        )

        record_count = df_bronze.count()

        (
            df_bronze.write
            .format("delta")
            .mode("append")                              # NEVER overwrite raw
            .option("mergeSchema", "true")               # Allow new upstream columns
            .partitionBy("ingest_date")
            .save(self.output_path)
        )

        return record_count

    def enable_time_travel_retention(self, spark: SparkSession) -> None:
        """
        Set Delta table properties for time travel.

        Senior Pattern: Time Travel.
        After this, you can run:
            spark.read.format("delta")
                  .option("versionAsOf", 3)
                  .load(path)
        to debug exactly what the Bronze table looked like at version 3.
        """
        retention_days = self.config["spark"].get("delta_log_retention_days", 30)
        spark.sql(f"""
            ALTER TABLE delta.`{self.output_path}`
            SET TBLPROPERTIES (
                'delta.logRetentionDuration' = 'interval {retention_days} days',
                'delta.deletedFileRetentionDuration' = 'interval {retention_days} days'
            )
        """)
