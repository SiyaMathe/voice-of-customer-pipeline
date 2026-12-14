"""
tests/test_quality/test_quality_report.py
=========================================
Unit tests for QualityReport aggregation logic. No SparkSession required.
"""

import pytest

from src.quality.validator import (
    DataQualityValidator,
    ExpectationResult,
    QualityReport,
)


def _result(passed: bool, severity: str) -> ExpectationResult:
    return ExpectationResult(
        expectation="expect_column_values_to_not_be_null",
        column="rating",
        passed=passed,
        severity=severity,
        observed=1.0 if passed else 0.5,
        threshold=0.99,
        message="test",
    )


def _report(*results: ExpectationResult) -> QualityReport:
    return QualityReport(
        layer="silver",
        batch_id="abcdef1234567890",
        run_ts="2026-01-01T00:00:00+00:00",
        results=list(results),
    )


def test_empty_report_passes():
    report = _report()
    assert report.passed
    assert report.error_count == 0
    assert report.warning_count == 0


def test_failed_warning_does_not_fail_report():
    report = _report(_result(True, "ERROR"), _result(False, "WARNING"))
    assert report.passed
    assert report.warning_count == 1
    assert report.error_count == 0


def test_failed_error_fails_report():
    report = _report(_result(True, "ERROR"), _result(False, "ERROR"))
    assert not report.passed
    assert report.error_count == 1


def test_summary_contains_counts_and_short_batch_id():
    report = _report(
        _result(True, "ERROR"), _result(False, "ERROR"), _result(False, "WARNING")
    )
    summary = report.summary()
    assert "[silver]" in summary
    assert "batch=abcdef12" in summary
    assert "1/3 passed" in summary
    assert "1 errors" in summary
    assert "1 warnings" in summary


def test_validator_reads_gates_for_its_layer_only():
    config = {
        "quality_gates": {
            "silver": [{"expectation": "a"}],
            "gold": [{"expectation": "b"}, {"expectation": "c"}],
        }
    }
    validator = DataQualityValidator(config, layer="gold", batch_id="x")
    assert len(validator.gates) == 2


def test_validator_with_no_gates_for_layer_has_empty_gate_list():
    validator = DataQualityValidator({}, layer="silver", batch_id="x")
    assert validator.gates == []


def test_run_expectation_rejects_unknown_type():
    validator = DataQualityValidator({}, layer="silver", batch_id="x")
    with pytest.raises(ValueError, match="expect_magic"):
        validator._run_expectation(None, {"expectation": "expect_magic"}, 0)
