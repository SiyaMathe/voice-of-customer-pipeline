"""
src/quality/validator.py
========================
Data Quality Validation Engine — Great Expectations style.

Senior Pattern: Automated Data Contracts.
Instead of manually inspecting DataFrames, every quality gate
is defined in pipeline_config.yaml. This class reads those
contracts and automatically:
  - Fails the pipeline (raises DataQualityError) if an ERROR-severity
    expectation is breached.
  - Logs a warning and continues if a WARNING-severity expectation fails.

This mirrors the pattern used in the Mercedes-Benz MRS pipeline
where ADF IfCondition activities halted ingestion on quality failures.

Classes:
    DataQualityValidator : Runs all expectations for a given layer.
    DataQualityError     : Raised on ERROR-severity failures.
    QualityReport        : Structured report of all expectation results.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger("VoC.Quality")


# ==============================================================
# Custom Exception
# ==============================================================


class DataQualityError(Exception):
    """
    Raised when an ERROR-severity quality expectation is breached.
    Propagates up to the notebook to halt the pipeline run.
    """


# ==============================================================
# Result Data Classes
# ==============================================================


@dataclass
class ExpectationResult:
    """Result of a single quality expectation check."""

    expectation: str
    column: str | None
    passed: bool
    severity: str
    observed: float | None
    threshold: float | None
    message: str


@dataclass
class QualityReport:
    """Aggregated report from a full layer validation run."""

    layer: str
    batch_id: str
    run_ts: str
    results: list[ExpectationResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(r.passed or r.severity == "WARNING" for r in self.results)

    @property
    def error_count(self) -> int:
        return sum(1 for r in self.results if not r.passed and r.severity == "ERROR")

    @property
    def warning_count(self) -> int:
        return sum(1 for r in self.results if not r.passed and r.severity == "WARNING")

    def summary(self) -> str:
        total = len(self.results)
        passed = sum(1 for r in self.results if r.passed)
        return (
            f"Quality Report [{self.layer}] | "
            f"batch={self.batch_id[:8]} | "
            f"{passed}/{total} passed | "
            f"{self.error_count} errors | {self.warning_count} warnings"
        )


# ==============================================================
# Validator
# ==============================================================


class DataQualityValidator:
    """
    Runs data quality expectations against a Spark DataFrame.

    Expectations are loaded from pipeline_config.yaml:
        config["quality_gates"]["silver"] → list of expectation dicts

    Usage:
        validator = DataQualityValidator(config, layer="silver", batch_id=run_id)
        report = validator.validate(df_silver)
        # Raises DataQualityError if any ERROR-severity check fails.

    Args:
        config   : Full pipeline config dict.
        layer    : Medallion layer to validate ("silver" | "gold_sentiment").
        batch_id : UUID for this pipeline run (attached to report).
    """

    _SUPPORTED = frozenset(
        {
            "expect_column_values_to_be_between",
            "expect_column_values_to_not_be_null",
            "expect_table_row_count_to_be_between",
        }
    )

    def __init__(self, config: dict, layer: str, batch_id: str) -> None:
        self.config = config
        self.layer = layer
        self.batch_id = batch_id
        self.gates = config.get("quality_gates", {}).get(layer, [])

    def validate(self, df: DataFrame) -> QualityReport:
        """
        Run all configured expectations against the DataFrame.

        Raises:
            DataQualityError : If any ERROR-severity expectation fails.

        Returns:
            QualityReport with full results for audit logging.
        """
        report = QualityReport(
            layer=self.layer,
            batch_id=self.batch_id,
            run_ts=datetime.now(UTC).isoformat(),
        )

        # Cache the DataFrame to avoid re-scanning for each check
        df.cache()
        total_rows = df.count()

        for gate in self.gates:
            expectation = gate.get("expectation", "")
            severity = gate.get("severity", "ERROR").upper()

            if expectation not in self._SUPPORTED:
                logger.warning(
                    "Unsupported expectation type: %s — skipping.", expectation
                )
                continue

            result = self._run_expectation(df, gate, total_rows)
            report.results.append(result)

            # Log result
            emoji = "✅" if result.passed else ("⚠️" if severity == "WARNING" else "❌")
            logger.info(
                "%s  [%s] %-50s | observed=%-10s | severity=%s",
                emoji,
                self.layer,
                result.message,
                f"{result.observed:.4f}" if result.observed is not None else "N/A",
                severity,
            )

        df.unpersist()

        # Raise on any ERROR failures
        if report.error_count > 0:
            failed = [
                r.message
                for r in report.results
                if not r.passed and r.severity == "ERROR"
            ]
            raise DataQualityError(
                f"Data quality FAILED for layer '{self.layer}'. "
                f"{report.error_count} ERROR expectation(s) breached:\n"
                + "\n".join(f"  - {m}" for m in failed)
            )

        logger.info("🎯  %s", report.summary())
        return report

    # ----------------------------------------------------------
    # Expectation Dispatchers
    # ----------------------------------------------------------

    def _run_expectation(
        self,
        df: DataFrame,
        gate: dict,
        total_rows: int,
    ) -> ExpectationResult:
        exp = gate["expectation"]

        if exp == "expect_column_values_to_be_between":
            return self._check_between(df, gate, total_rows)
        elif exp == "expect_column_values_to_not_be_null":
            return self._check_not_null(df, gate, total_rows)
        elif exp == "expect_table_row_count_to_be_between":
            return self._check_row_count(gate, total_rows)
        raise ValueError(f"Unsupported expectation type: {exp}")

    def _check_between(
        self, df: DataFrame, gate: dict, total_rows: int
    ) -> ExpectationResult:
        col = gate["column"]
        min_val: Any = gate.get("min_value")
        max_val: Any = gate.get("max_value")
        mostly = gate.get("mostly", 1.0)
        sev = gate.get("severity", "ERROR")

        # Handle date strings as string comparisons
        if isinstance(max_val, str) and max_val == "today":
            from datetime import date

            max_val = str(date.today())

        passing_rows = df.filter(
            F.col(col).isNotNull()
            & F.col(col).cast("string").between(str(min_val), str(max_val))
            if isinstance(min_val, str)
            else F.col(col).isNotNull() & F.col(col).between(min_val, max_val)
        ).count()

        observed_pct = passing_rows / total_rows if total_rows > 0 else 0.0
        passed = observed_pct >= mostly

        return ExpectationResult(
            expectation=gate["expectation"],
            column=col,
            passed=passed,
            severity=sev,
            observed=observed_pct,
            threshold=mostly,
            message=(
                f"{col}: {observed_pct:.2%} in [{min_val}, {max_val}] "
                f"(threshold: {mostly:.2%})"
            ),
        )

    def _check_not_null(
        self, df: DataFrame, gate: dict, total_rows: int
    ) -> ExpectationResult:
        col = gate["column"]
        mostly = gate.get("mostly", 1.0)
        sev = gate.get("severity", "ERROR")

        non_null_count = df.filter(F.col(col).isNotNull()).count()
        observed_pct = non_null_count / total_rows if total_rows > 0 else 0.0
        passed = observed_pct >= mostly

        return ExpectationResult(
            expectation=gate["expectation"],
            column=col,
            passed=passed,
            severity=sev,
            observed=observed_pct,
            threshold=mostly,
            message=f"{col}: {observed_pct:.2%} non-null (threshold: {mostly:.2%})",
        )

    def _check_row_count(self, gate: dict, total_rows: int) -> ExpectationResult:
        min_rows = gate.get("min_value", 0)
        max_rows = gate.get("max_value", float("inf"))
        sev = gate.get("severity", "WARNING")
        passed = min_rows <= total_rows <= max_rows

        return ExpectationResult(
            expectation=gate["expectation"],
            column=None,
            passed=passed,
            severity=sev,
            observed=float(total_rows),
            threshold=float(min_rows),
            message=(
                f"Row count: {total_rows:,} "
                f"(expected: [{min_rows:,} – {max_rows:,}])"
            ),
        )
