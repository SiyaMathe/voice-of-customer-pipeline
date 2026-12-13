"""
src/base.py
===========
Abstract Base Classes (ABCs) for the VoC pipeline.

Senior Pattern: Interface-Based Design.
The notebook orchestrator only depends on these abstractions.
Swapping from a local CSV loader to an ADLS Parquet loader
requires zero changes in the notebook — only a new concrete
class that implements the same interface.

Key concepts implemented:
  - Abstract Base Classes for Loader and Transformer
  - BaseTransformer automatically appends lineage metadata columns
    to every DataFrame it processes, enabling full data traceability
  - Type-annotated signatures for IDE completion and code readability
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# ==============================================================
# Abstract Loader Interface
# ==============================================================


class BaseLoader(ABC):
    """
    Abstract interface for all data loaders.

    Any concrete loader (CSV, Parquet, Delta, API, Kafka) must
    implement .load() and .validate_schema(). The notebook
    calls .load() and never needs to know the underlying storage.
    """

    def __init__(self, config: dict, source_key: str) -> None:
        self.config = config
        self.source_key = source_key
        self.source_config = config["sources"][source_key]

    @abstractmethod
    def load(self, spark: SparkSession) -> DataFrame:
        """
        Load raw data and return a Spark DataFrame.
        Must also attach _source_file and _ingestion_timestamp
        lineage columns before returning.
        """
        raise NotImplementedError

    @abstractmethod
    def validate_schema(self, df: DataFrame) -> tuple[DataFrame, DataFrame | None]:
        """
        Validate incoming DataFrame against the schema contract
        defined in pipeline_config.yaml.

        Returns:
            valid_df   : Rows that pass schema validation.
            quarantine : Rows that violated the schema contract, or None
                         when the source has no contract to enforce.
        """
        raise NotImplementedError

    def _get_schema_contract(self) -> dict | None:
        """Pull schema contract from config if it exists."""
        return self.config.get("schema_contracts", {}).get(self.source_key)


# ==============================================================
# Abstract Transformer Interface + Lineage Mixin
# ==============================================================


class BaseTransformer(ABC):
    """
    Abstract base for all transformers (Bronze→Silver, Silver→Gold).

    Senior Pattern: Automatic Lineage Injection.
    Every time transform() is called, _attach_lineage_columns()
    adds metadata that allows any record in Gold to be traced
    back to the exact source file and batch run that produced it.

    Lineage columns added to every output DataFrame:
      _source_file         : Origin file or table path
      _ingestion_timestamp : UTC timestamp of raw ingestion
      _batch_id            : UUID uniquely identifying this pipeline run
      _transformed_by      : Class name of the transformer (code traceability)
      _transformation_ts   : UTC timestamp this transformation was applied
      _pipeline_version    : Semver from config for schema change tracking
    """

    def __init__(self, config: dict, batch_id: str) -> None:
        self.config = config
        self.batch_id = batch_id
        self.transformer_name = self.__class__.__name__
        self.pipeline_version = config["pipeline"].get("version", "unknown")

    @abstractmethod
    def transform(self, *args: Any, **kwargs: Any) -> Any:
        """
        Apply business transformation logic.

        Each layer has its own inputs and outputs (Silver joins metadata,
        Gold returns two tables), so subclasses narrow this signature.
        Concrete subclasses must call _attach_lineage_columns()
        before returning.
        """
        raise NotImplementedError

    def _attach_lineage_columns(
        self,
        df: DataFrame,
        source_path: str,
        ingestion_ts: str | None = None,
    ) -> DataFrame:
        """
        Attach standardised lineage/audit columns to a DataFrame.
        Called by every concrete transformer before returning.

        Args:
            df            : The transformed Spark DataFrame.
            source_path   : Path/name of the origin data source.
            ingestion_ts  : Original ingestion timestamp (propagated
                            from Bronze through Silver to Gold).
        Returns:
            DataFrame with lineage columns appended.
        """
        now_utc = datetime.now(UTC).isoformat()

        return (
            df.withColumn("_source_file", F.lit(source_path).cast(StringType()))
            .withColumn(
                "_ingestion_timestamp",
                F.lit(ingestion_ts or now_utc).cast(StringType()),
            )
            .withColumn("_batch_id", F.lit(self.batch_id).cast(StringType()))
            .withColumn(
                "_transformed_by", F.lit(self.transformer_name).cast(StringType())
            )
            .withColumn("_transformation_ts", F.lit(now_utc).cast(StringType()))
            .withColumn(
                "_pipeline_version", F.lit(self.pipeline_version).cast(StringType())
            )
        )
