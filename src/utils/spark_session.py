"""
src/utils/spark_session.py
==========================
SparkSession factory for the VoC pipeline.

Senior Pattern: Centralised, config-driven Spark initialisation.
All Spark tuning parameters (shuffle partitions, broadcast
threshold, AQE, Delta optimisations) are set from the YAML
config — never scattered across notebook cells.

On Databricks: SparkSession.getActiveSession() is returned
  (the cluster already manages the session).
On local/CI:   A new local session is created with Delta Lake
  and the configured tuning parameters.

Usage:
    from src.utils.spark_session import SparkSessionFactory
    spark = SparkSessionFactory.get_or_create(config)
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


class SparkSessionFactory:
    """
    Creates or retrieves a SparkSession tuned for the VoC pipeline.
    """

    @staticmethod
    def get_or_create(config: dict) -> SparkSession:
        """
        Return an existing SparkSession (on Databricks) or build
        a new one with config-driven optimisation settings (local/CI).

        Args:
            config : Loaded pipeline config dict.

        Returns:
            Configured SparkSession.
        """
        spark_cfg = config.get("spark", {})
        app_name = spark_cfg.get("app_name", "VoC_Pipeline")

        # On Databricks, the session already exists — just return it
        if SparkSessionFactory._is_databricks():
            spark = SparkSession.getActiveSession()
            if spark is None:
                raise RuntimeError(
                    "No active Spark session found on Databricks. "
                    "This should not happen — please check cluster state."
                )
            # Still apply our tuning configs to the existing session
            SparkSessionFactory._apply_configs(spark, spark_cfg)
            return spark

        # Local / CI mode — build a new session with Delta Lake support
        builder = (
            SparkSession.builder.appName(app_name)
            .master("local[*]")
            # In local mode the driver JVM runs every task. Spark's 1g default
            # heap runs out during the Silver MERGE INTO on 700K reviews.
            # Must be set before the JVM starts, so it lives in the builder.
            .config("spark.driver.memory", spark_cfg.get("local_driver_memory", "4g"))
            # Increase JVM stack size for local mode.
            # Deep Spark query plans (multi-step transformations on 700K+ rows)
            # can cause StackOverflowError in the default 512KB JVM stack.
            # 4MB is sufficient for complex pipelines; Databricks clusters
            # use larger defaults automatically.
            .config("spark.driver.extraJavaOptions", "-Xss4m")
            .config("spark.executor.extraJavaOptions", "-Xss4m")
            .config(
                "spark.jars.packages",
                "io.delta:delta-spark_2.12:3.2.0",
            )
            .config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension",
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
        )
        spark = builder.getOrCreate()
        SparkSessionFactory._apply_configs(spark, spark_cfg)
        spark.sparkContext.setLogLevel("WARN")
        return spark

    @staticmethod
    def _apply_configs(spark: SparkSession, spark_cfg: dict) -> None:
        """
        Apply tuning parameters from config to an existing session.
        Safe to call on both Databricks and local sessions.
        """
        shuffle_partitions = spark_cfg.get("shuffle_partitions", 200)
        broadcast_threshold = spark_cfg.get("broadcast_threshold_mb", 10)
        enable_aqe = spark_cfg.get("enable_adaptive_query", True)

        spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
        spark.conf.set(
            "spark.sql.autoBroadcastJoinThreshold",
            str(broadcast_threshold * 1024 * 1024),  # convert MB → bytes
        )
        spark.conf.set("spark.sql.adaptive.enabled", str(enable_aqe).lower())
        # Delta Lake optimisations
        spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
        spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

    @staticmethod
    def _is_databricks() -> bool:
        return "DATABRICKS_RUNTIME_VERSION" in os.environ
