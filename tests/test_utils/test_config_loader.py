"""
tests/test_utils/test_config_loader.py
======================================
Unit tests for ConfigLoader. Pure Python, no SparkSession required.
"""

from pathlib import Path

import pytest

from src.utils.config_loader import ConfigLoader

REPO_ROOT = Path(__file__).resolve().parents[2]
REAL_CONFIG = REPO_ROOT / "config" / "pipeline_config.yaml"

MINIMAL_YAML = """
pipeline: {name: t, version: "0.0.1"}
sources: {}
layers:
  silver: {path: data/silver}
audit: {}
quality_gates: {}
"""


def _write_config(tmp_path: Path, body: str) -> Path:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    path = config_dir / "pipeline_config.yaml"
    path.write_text(body, encoding="utf-8")
    return path


def test_loads_repository_config():
    config = ConfigLoader.load(REAL_CONFIG)
    for key in ("pipeline", "sources", "layers", "audit", "quality_gates"):
        assert key in config


def test_injects_project_root_as_parent_of_config_dir(tmp_path):
    path = _write_config(tmp_path, MINIMAL_YAML)
    config = ConfigLoader.load(path)
    assert Path(config["_project_root"]) == tmp_path.resolve()


def test_accepts_string_path(tmp_path):
    path = _write_config(tmp_path, MINIMAL_YAML)
    assert ConfigLoader.load(str(path))["pipeline"]["name"] == "t"


def test_missing_file_raises_file_not_found(tmp_path):
    with pytest.raises(FileNotFoundError):
        ConfigLoader.load(tmp_path / "does_not_exist.yaml")


def test_missing_required_sections_raises_value_error(tmp_path):
    path = _write_config(tmp_path, "pipeline: {name: t}\nsources: {}\n")
    with pytest.raises(ValueError, match="layers"):
        ConfigLoader.load(path)


def test_get_layer_path_returns_configured_path():
    config = {"layers": {"silver": {"path": "data/silver"}}}
    assert ConfigLoader.get_layer_path(config, "silver") == "data/silver"


def test_get_layer_path_unknown_layer_raises_key_error():
    with pytest.raises(KeyError, match="platinum"):
        ConfigLoader.get_layer_path({"layers": {}}, "platinum")


def test_is_databricks_reads_runtime_env_var(monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    assert ConfigLoader.is_databricks() is False
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "14.3")
    assert ConfigLoader.is_databricks() is True


def test_repository_quality_gates_are_all_supported():
    """Every gate in the shipped config must be one the validator can run."""
    from src.quality.validator import DataQualityValidator

    config = ConfigLoader.load(REAL_CONFIG)
    for layer_gates in config["quality_gates"].values():
        for gate in layer_gates:
            assert gate["expectation"] in DataQualityValidator._SUPPORTED
            assert gate.get("severity", "ERROR") in {"ERROR", "WARNING"}
