"""
src/utils/logger.py
===================
Structured Audit Logger for the VoC Pipeline.

Senior Pattern: Observability-First Logging.

Instead of scattered print() statements, every pipeline event
is written to BOTH:
  1. The Python standard logging stream (console / Databricks driver logs)
  2. A persistent Delta Lake audit table (audit.job_run_log)

This means six months after a run, you can open the audit table
and prove EXACTLY what happened: how many records were ingested,
which step failed, what the record counts were at each layer,
and how long each step took.

Classes:
    DataAuditLogger   — Primary logger. Call log_step() after each stage.
    PipelineRunContext — Context manager that auto-logs run start/end.

Usage (in notebook):
    audit = DataAuditLogger(spark, config, batch_id="abc123", job_name="VoC_ETL")
    audit.log_step("BRONZE_INGEST", record_count=1_050_000, status="SUCCESS")
    audit.log_step("SILVER_CLEAN",  record_count=1_002_000, status="SUCCESS",
                   extra={"quarantine_count": 48_000})
"""

from __future__ import annotations

import logging
import sys
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from src.utils.catalog import register_existing_delta_table

# ==============================================================
# Module-level Python logger (console + Databricks driver logs)
# ==============================================================


def _build_console_logger(name: str, level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    return logger


# ==============================================================
# Audit Log Delta Table Schema
# ==============================================================

_AUDIT_SCHEMA = StructType(
    [
        StructField("batch_id", StringType(), nullable=False),
        StructField("job_name", StringType(), nullable=False),
        StructField("step_name", StringType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("record_count", LongType(), nullable=True),
        StructField("duration_seconds", LongType(), nullable=True),
        StructField("run_timestamp", StringType(), nullable=False),
        StructField("environment", StringType(), nullable=True),
        StructField("pipeline_version", StringType(), nullable=True),
        StructField("extra_metadata", StringType(), nullable=True),  # JSON string
        StructField("error_message", StringType(), nullable=True),
    ]
)


# ==============================================================
# DataAuditLogger
# ==============================================================


class DataAuditLogger:
    """
    Structured, dual-output audit logger for the VoC pipeline.

    Writes every pipeline event to:
      - Console (Python logging, visible in Databricks driver output)
      - Delta table at config["audit"]["job_log_table"]

    Args:
        spark           : Active SparkSession.
        config          : Full pipeline config dict (from ConfigLoader).
        batch_id        : UUID for this pipeline run (shared across all steps).
        job_name        : Human-readable job name (e.g. "VoC_ETL_Beauty").
    """

    def __init__(
        self,
        spark: SparkSession,
        config: dict,
        batch_id: str,
        job_name: str,
    ) -> None:
        self.spark = spark
        self.config = config
        self.batch_id = batch_id
        self.job_name = job_name
        self.environment = config["pipeline"].get("environment", "unknown")
        self.pipeline_version = config["pipeline"].get("version", "unknown")
        self.audit_table = config["audit"]["job_log_table"]
        self.log_level = config["pipeline"].get("log_level", "INFO")

        self._logger = _build_console_logger(
            name=f"VoC.{job_name}",
            level=self.log_level,
        )
        self._step_timers: dict[str, float] = {}

        self._ensure_audit_database()

    # ----------------------------------------------------------
    # Public API
    # ----------------------------------------------------------

    def start_step(self, step_name: str) -> None:
        """Record the start time of a pipeline step for duration tracking."""
        self._step_timers[step_name] = time.time()
        self._logger.info(
            "▶  STEP STARTED  | batch=%s | step=%s",
            self.batch_id[:8],
            step_name,
        )

    def log_step(
        self,
        step_name: str,
        record_count: int | None = None,
        status: str = "SUCCESS",
        extra: dict[str, Any] | None = None,
        error_message: str | None = None,
    ) -> None:
        """
        Log the completion of a pipeline step.

        Args:
            step_name     : Identifier for the pipeline stage (e.g. "BRONZE_INGEST").
            record_count  : Number of records processed in this step.
            status        : "SUCCESS" | "WARNING" | "FAILED"
            extra         : Any additional key-value metadata to persist.
            error_message : Exception message if status is "FAILED".
        """
        duration = self._compute_duration(step_name)
        now_utc = datetime.now(UTC).isoformat()
        import json

        extra_str = json.dumps(extra) if extra else None

        # Console log
        emoji = {"SUCCESS": "✅", "WARNING": "⚠️", "FAILED": "❌"}.get(status, "ℹ️")
        self._logger.info(
            "%s  batch=%s | step=%-25s | status=%-8s | records=%s | duration=%ss",
            emoji,
            self.batch_id[:8],
            step_name,
            status,
            f"{record_count:,}" if record_count is not None else "N/A",
            duration if duration is not None else "N/A",
        )
        if error_message:
            self._logger.error("   ERROR DETAIL: %s", error_message)

        # Delta table write
        try:
            row = [
                (
                    self.batch_id,
                    self.job_name,
                    step_name,
                    status,
                    record_count,
                    duration,
                    now_utc,
                    self.environment,
                    self.pipeline_version,
                    extra_str,
                    error_message,
                )
            ]
            audit_df = self.spark.createDataFrame(row, schema=_AUDIT_SCHEMA)
            (
                audit_df.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .saveAsTable(self.audit_table)
            )
        except Exception as exc:  # noqa: BLE001  # pragma: no cover
            # Never let audit logging crash the main pipeline
            self._logger.warning("Audit table write failed (non-fatal): %s", exc)

    def log_warning(self, message: str, step_name: str = "GENERAL") -> None:
        """Log a non-fatal warning to console and audit table."""
        self._logger.warning("⚠️  %s | step=%s", message, step_name)
        self.log_step(step_name, status="WARNING", error_message=message)

    def log_pipeline_start(self) -> None:
        self._logger.info(
            "🚀  PIPELINE START | job=%s | batch=%s | env=%s | v=%s",
            self.job_name,
            self.batch_id,
            self.environment,
            self.pipeline_version,
        )
        self.log_step("PIPELINE_START", status="SUCCESS")

    def log_pipeline_end(self, final_status: str = "SUCCESS") -> None:
        total_duration = self._compute_duration("PIPELINE_START")
        self._logger.info(
            "🏁  PIPELINE END   | job=%s | batch=%s | status=%s | total=%ss",
            self.job_name,
            self.batch_id,
            final_status,
            total_duration,
        )
        self.log_step(
            "PIPELINE_END",
            status=final_status,
            extra={"total_duration_seconds": total_duration},
        )

    # ----------------------------------------------------------
    # Internal helpers
    # ----------------------------------------------------------

    def _compute_duration(self, step_name: str) -> int | None:
        start = self._step_timers.get(step_name)
        if start is None:
            # If start_step wasn't called, treat log_step itself as start
            self._step_timers[step_name] = time.time()
            return 0
        return int(time.time() - start)

    def _ensure_audit_database(self) -> None:
        """Create audit database and table if they don't exist."""
        try:
            db = self.audit_table.split(".")[0]
            self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
            register_existing_delta_table(self.spark, self.audit_table)
            self._logger.debug("Audit database '%s' ready.", db)
        except Exception as exc:  # noqa: BLE001  # pragma: no cover
            self._logger.warning("Could not create audit database (non-fatal): %s", exc)


# ==============================================================
# Context Manager — Clean run lifecycle management
# ==============================================================


@contextmanager
def pipeline_run(audit: DataAuditLogger):
    """
    Context manager that auto-logs pipeline start and end,
    and captures any uncaught exceptions.

    Usage in notebook:
        with pipeline_run(audit):
            df_bronze = loader.load(spark)
            ...
    """
    audit.log_pipeline_start()
    audit.start_step("PIPELINE_START")
    try:
        yield audit
        audit.log_pipeline_end("SUCCESS")
    except Exception as exc:
        audit.log_step(
            "PIPELINE_FAILURE",
            status="FAILED",
            error_message=str(exc),
        )
        audit.log_pipeline_end("FAILED")
        raise
