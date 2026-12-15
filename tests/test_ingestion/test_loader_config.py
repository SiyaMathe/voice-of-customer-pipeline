"""
tests/test_ingestion/test_loader_config.py
==========================================
Unit tests for loader configuration handling (path resolution,
salt bucket defaults, schema contracts). No SparkSession required.
"""

from pathlib import Path

import pytest

from src.ingestion.loader import AmazonReviewsLoader, ProductMetadataLoader


@pytest.fixture
def config():
    return {
        "_project_root": "/project",
        "pipeline": {"name": "t", "version": "0.0.1"},
        "sources": {
            "amazon_reviews": {
                "local_path": "data/raw/reviews.parquet",
                "remote_path": "abfss://raw@lake/reviews",
            },
            "product_metadata": {
                "local_path": "data/raw/meta.parquet",
                "remote_path": "abfss://raw@lake/meta",
            },
        },
        "schema_contracts": {"amazon_reviews": {"quarantine_on_violation": True}},
        "skew_mitigation": {"salt_buckets": 7},
    }


@pytest.fixture(autouse=True)
def not_on_databricks(monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)


def test_local_path_resolves_against_project_root(config):
    loader = AmazonReviewsLoader(config)
    assert Path(loader._resolve_path()) == Path("/project/data/raw/reviews.parquet")


def test_local_path_used_as_is_without_project_root(config):
    del config["_project_root"]
    loader = AmazonReviewsLoader(config)
    assert loader._resolve_path() == "data/raw/reviews.parquet"


def test_remote_path_used_on_databricks(config, monkeypatch):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "14.3")
    loader = AmazonReviewsLoader(config)
    assert loader._resolve_path() == "abfss://raw@lake/reviews"


def test_salt_buckets_from_config(config):
    assert AmazonReviewsLoader(config).salt_buckets == 7


def test_explicit_salt_buckets_override_config(config):
    assert AmazonReviewsLoader(config, salt_buckets=3).salt_buckets == 3


def test_salt_buckets_default_when_not_configured(config):
    del config["skew_mitigation"]
    assert AmazonReviewsLoader(config).salt_buckets == 50


def test_schema_contract_lookup(config):
    assert AmazonReviewsLoader(config)._get_schema_contract() == {
        "quarantine_on_violation": True
    }
    assert ProductMetadataLoader(config)._get_schema_contract() is None


def test_unknown_source_key_raises(config):
    with pytest.raises(KeyError):
        AmazonReviewsLoader(config, source_key="missing_source")
