"""
src/utils/config_loader.py
==========================
YAML configuration loader for the VoC pipeline.

Senior Pattern: Metadata-Driven Pipelines.
All pipeline behaviour — source paths, schema contracts, quality
thresholds, Spark tuning parameters — is loaded from a single
YAML file. This means a data engineer can onboard a new data
source or adjust quality thresholds WITHOUT touching Python code.

Usage:
    from src.utils.config_loader import ConfigLoader
    config = ConfigLoader.load("config/pipeline_config.yaml")
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml


class ConfigLoader:
    """
    Loads and validates the pipeline YAML configuration file.

    The loaded config is a plain Python dict, so it works
    identically in local development, unit tests, and on
    a Databricks cluster (just update the path).
    """

    @staticmethod
    def load(config_path: str | Path) -> dict[str, Any]:
        """
        Load pipeline configuration from a YAML file.

        Args:
            config_path : Path to pipeline_config.yaml.

        Returns:
            Parsed configuration as a nested dict.

        Raises:
            FileNotFoundError : If the config file does not exist.
            ValueError        : If required top-level keys are missing.
        """
        config_path = Path(config_path)
        if not config_path.exists():
            raise FileNotFoundError(
                f"Pipeline config not found at: {config_path.resolve()}\n"
                f"Expected: ../config/pipeline_config.yaml (from notebooks/)"
            )

        with config_path.open("r", encoding="utf-8") as fh:
            config = yaml.safe_load(fh)

        # Inject the project root so all loaders can resolve relative paths
        # correctly regardless of the working directory (notebook vs. project root).
        # The project root is the directory that CONTAINS the config/ folder.
        config["_project_root"] = str(config_path.resolve().parent.parent)

        ConfigLoader._validate(config, config_path)
        return config

    @staticmethod
    def _validate(config: dict, path: Path) -> None:
        """Basic structural validation of the config."""
        required_keys = ["pipeline", "sources", "layers", "audit", "quality_gates"]
        missing = [k for k in required_keys if k not in config]
        if missing:
            raise ValueError(
                f"Config at '{path}' is missing required sections: {missing}\n"
                f"Please check the template in config/pipeline_config.yaml"
            )

    @staticmethod
    def get_layer_path(config: dict, layer: str) -> str:
        """
        Resolve a Medallion layer path.
        Automatically prefers the remote path on Databricks
        and falls back to the local path for development.

        Args:
            config : Loaded config dict.
            layer  : One of 'bronze', 'silver', 'gold_sentiment', etc.

        Returns:
            Resolved string path for Delta table writes.
        """
        layer_config = config["layers"].get(layer)
        if not layer_config:
            raise KeyError(f"Layer '{layer}' not found in config['layers'].")
        return layer_config["path"]

    @staticmethod
    def is_databricks() -> bool:
        """Detect whether code is running on a Databricks cluster."""
        return "DATABRICKS_RUNTIME_VERSION" in os.environ
