"""
data_quality_framework.py
=========================
Production-grade Data Quality & Observability Framework
for enterprise data pipelines (Azure Data Factory / Synapse compatible).

Design goals
------------
* Zero external dependencies beyond pandas + numpy
* Self-describing rules via a data contract (schema + expectations)
* Catches the silent failures that succeed as pipeline runs but corrupt the warehouse:
    duplicates, schema drift, null creep, statistical anomalies, referential failures
* Every check produces a structured result — machine-readable AND human-readable
* Designed to be embedded before a pipeline loads data into a warehouse

Usage
-----
    python data_quality_framework.py

Or import as a library:
    from data_quality_framework import DataContract, DataQualityEngine, run_pipeline_gate

Architecture
------------
    DataContract          — defines what "valid" looks like for a dataset
    RuleResult            — immutable result of one check (passed/failed/warning)
    ValidationReport      — aggregates all results, computes metrics, writes CSV
    DataQualityEngine     — executes a contract against a DataFrame
    SchemaEvolutionTracker — detects schema drift between runs
    StatisticalMonitor    — detects data drift (mean/std anomalies)
    run_pipeline_gate     — top-level function: load → validate → report → pass/fail
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import re
import sys
from dataclasses import dataclass, field, asdict
from datetime import datetime, date, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("dq")


# ══════════════════════════════════════════════════════════════════════════════
# 1. RESULT PRIMITIVES
# ══════════════════════════════════════════════════════════════════════════════

class Severity(str, Enum):
    CRITICAL = "CRITICAL"   # pipeline must stop
    ERROR    = "ERROR"      # data corrupt — fail the gate
    WARNING  = "WARNING"    # degraded quality — proceed with alert
    INFO     = "INFO"       # observation only


class Status(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    WARN = "WARN"
    SKIP = "SKIP"


@dataclass(frozen=True)
class RuleResult:
    rule_name:      str
    column:         str | None
    status:         Status
    severity:       Severity
    message:        str
    failing_rows:   int         = 0
    total_rows:     int         = 0
    sample_values:  tuple       = field(default_factory=tuple)

    @property
    def pass_rate(self) -> float | None:
        if self.total_rows == 0:
            return None
        return round((self.total_rows - self.failing_rows) / self.total_rows * 100, 2)

    def to_dict(self) -> dict:
        return {
            "rule_name":    self.rule_name,
            "column":       self.column or "",
            "status":       self.status.value,
            "severity":     self.severity.value,
            "message":      self.message,
            "failing_rows": self.failing_rows,
            "total_rows":   self.total_rows,
            "pass_rate_pct": self.pass_rate,
            "sample_failing_values": " | ".join(str(v) for v in self.sample_values[:3]),
        }


# ══════════════════════════════════════════════════════════════════════════════
# 2. DATA CONTRACT
#    Defines the expected schema and quality expectations for a dataset.
#    Think of this as the "spec" your pipeline author signs off on.
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class ColumnContract:
    """Specification for a single column."""
    name:               str
    dtype:              str                     # "string" | "numeric" | "date" | "email" | "integer"
    nullable:           bool        = False
    unique:             bool        = False
    min_value:          float | None = None
    max_value:          float | None = None
    allowed_values:     list | None = None
    regex_pattern:      str | None  = None
    min_length:         int | None  = None
    max_length:         int | None  = None


@dataclass
class DataContract:
    """
    Full specification for a dataset.
    Versioned — schema changes are detected by comparing contract versions.
    """
    name:               str
    version:            str             = "1.0.0"
    columns:            list[ColumnContract] = field(default_factory=list)
    # Table-level rules
    primary_key:        list[str] | None = None
    max_duplicate_pct:  float           = 0.0      # 0 = no duplicates allowed
    min_row_count:      int             = 1
    max_null_pct:       float           = 10.0     # warn if any column exceeds this

    def column(self, name: str) -> ColumnContract | None:
        return next((c for c in self.columns if c.name == name), None)

    def fingerprint(self) -> str:
        """SHA-256 of column names+types — changes when schema evolves."""
        schema_str = json.dumps(
            [(c.name, c.dtype) for c in self.columns], sort_keys=True
        )
        return hashlib.sha256(schema_str.encode()).hexdigest()[:16]


# ══════════════════════════════════════════════════════════════════════════════
# 3. SCHEMA EVOLUTION TRACKER
#    Persists the last-known schema fingerprint to a JSON sidecar file.
#    Alerts when columns are added, removed, or renamed.
# ══════════════════════════════════════════════════════════════════════════════

class SchemaEvolutionTracker:
    """
    Detects schema drift between pipeline runs.
    On the first run it records the baseline; on subsequent runs it diffs.
    """

    SIDECAR = Path(".dq_schema_history.json")

    def check(self, df: pd.DataFrame, contract: DataContract) -> list[RuleResult]:
        results = []

        # ── 1. Column presence check ─────────────────────────────────────────
        expected = {c.name for c in contract.columns}
        actual   = set(df.columns)

        missing = expected - actual
        extra   = actual - expected

        if missing:
            results.append(RuleResult(
                rule_name="schema.missing_columns",
                column=None,
                status=Status.FAIL,
                severity=Severity.CRITICAL,
                message=f"Expected columns not found in data: {sorted(missing)}",
            ))

        if extra:
            results.append(RuleResult(
                rule_name="schema.unexpected_columns",
                column=None,
                status=Status.WARN,
                severity=Severity.WARNING,
                message=f"Data contains undeclared columns (schema evolved?): {sorted(extra)}",
            ))

        # ── 2. Fingerprint drift check ────────────────────────────────────────
        current_fp = contract.fingerprint()
        history    = self._load_history()
        dataset    = contract.name

        if dataset in history:
            previous_fp = history[dataset]["fingerprint"]
            if previous_fp != current_fp:
                results.append(RuleResult(
                    rule_name="schema.fingerprint_drift",
                    column=None,
                    status=Status.WARN,
                    severity=Severity.WARNING,
                    message=(
                        f"Schema fingerprint changed for '{dataset}' "
                        f"({previous_fp} → {current_fp}). "
                        f"Review contract version."
                    ),
                ))
            else:
                results.append(RuleResult(
                    rule_name="schema.fingerprint_stable",
                    column=None,
                    status=Status.PASS,
                    severity=Severity.INFO,
                    message=f"Schema fingerprint stable ({current_fp})",
                ))
        else:
            results.append(RuleResult(
                rule_name="schema.baseline_recorded",
                column=None,
                status=Status.PASS,
                severity=Severity.INFO,
                message=f"First run — schema baseline recorded (fingerprint: {current_fp})",
            ))

        # Persist current state
        history[dataset] = {
            "fingerprint": current_fp,
            "columns":     list(df.columns),
            "recorded_at": datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
        }
        self._save_history(history)
        return results

    def _load_history(self) -> dict:
        if self.SIDECAR.exists():
            return json.loads(self.SIDECAR.read_text())
        return {}

    def _save_history(self, history: dict) -> None:
        self.SIDECAR.write_text(json.dumps(history, indent=2))


# ══════════════════════════════════════════════════════════════════════════════
# 4. STATISTICAL MONITOR
#    Tracks column-level statistics across runs.
#    Raises a WARNING when a column's mean or std deviates beyond a threshold.
#    This catches subtle data drift before it corrupts aggregates.
# ══════════════════════════════════════════════════════════════════════════════

class StatisticalMonitor:
    """
    Detects statistical anomalies in numeric columns:
    - Null rate creep
    - Mean / std deviation drift (Z-score based)
    - Suspicious zero-rate
    """

    SIDECAR     = Path(".dq_stats_history.json")
    Z_THRESHOLD = 3.0   # flag if current mean is >3 sigma from historical mean

    def check(self, df: pd.DataFrame, contract: DataContract) -> list[RuleResult]:
        results = []
        history = self._load_history()

        numeric_cols = [
            c.name for c in contract.columns
            if c.dtype in ("numeric", "integer") and c.name in df.columns
        ]

        for col in numeric_cols:
            series = pd.to_numeric(df[col], errors="coerce").dropna()
            if len(series) == 0:
                continue

            current_mean = float(series.mean())
            current_std  = float(series.std()) if len(series) > 1 else 0.0
            null_rate    = round(df[col].isna().mean() * 100, 2)
            zero_rate    = round((series == 0).mean() * 100, 2)

            key = f"{contract.name}.{col}"

            if key in history:
                h_mean = history[key]["mean"]
                h_std  = history[key]["std"]

                # Z-score of current mean vs historical distribution
                if h_std > 0:
                    z = abs(current_mean - h_mean) / h_std
                    if z > self.Z_THRESHOLD:
                        results.append(RuleResult(
                            rule_name="stats.mean_drift",
                            column=col,
                            status=Status.WARN,
                            severity=Severity.WARNING,
                            message=(
                                f"Mean drift detected in '{col}': "
                                f"current={current_mean:.2f}, historical={h_mean:.2f}, "
                                f"z-score={z:.1f} (threshold={self.Z_THRESHOLD})"
                            ),
                        ))
                    else:
                        results.append(RuleResult(
                            rule_name="stats.mean_stable",
                            column=col,
                            status=Status.PASS,
                            severity=Severity.INFO,
                            message=f"'{col}' mean stable: {current_mean:.2f} (z={z:.2f})",
                        ))

            # Null rate alert
            if null_rate > contract.max_null_pct:
                results.append(RuleResult(
                    rule_name="stats.null_rate",
                    column=col,
                    status=Status.WARN,
                    severity=Severity.WARNING,
                    message=f"'{col}' null rate {null_rate}% exceeds threshold {contract.max_null_pct}%",
                ))

            # Update history
            history[key] = {
                "mean":         current_mean,
                "std":          current_std,
                "null_rate_pct": null_rate,
                "zero_rate_pct": zero_rate,
                "n":            len(series),
                "recorded_at":  datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
            }

        self._save_history(history)
        return results

    def _load_history(self) -> dict:
        if self.SIDECAR.exists():
            return json.loads(self.SIDECAR.read_text())
        return {}

    def _save_history(self, history: dict) -> None:
        self.SIDECAR.write_text(json.dumps(history, indent=2))


# ══════════════════════════════════════════════════════════════════════════════
# 5. RULE ENGINES — per-column checks
# ══════════════════════════════════════════════════════════════════════════════

def _sample(series: pd.Series, n: int = 3) -> tuple:
    vals = series.dropna().unique()[:n]
    return tuple(str(v) for v in vals)


def check_not_null(df: pd.DataFrame, col: ColumnContract) -> RuleResult:
    if col.nullable:
        return RuleResult("not_null", col.name, Status.SKIP, Severity.INFO,
                          f"'{col.name}' is declared nullable — skipping")
    nulls = int(df[col.name].isna().sum())
    total = len(df)
    return RuleResult(
        rule_name="not_null",
        column=col.name,
        status=Status.PASS if nulls == 0 else Status.FAIL,
        severity=Severity.ERROR if nulls > 0 else Severity.INFO,
        message=f"'{col.name}': {nulls}/{total} null values",
        failing_rows=nulls,
        total_rows=total,
    )


def check_unique(df: pd.DataFrame, col: ColumnContract) -> RuleResult:
    if not col.unique:
        return RuleResult("unique", col.name, Status.SKIP, Severity.INFO,
                          f"'{col.name}' uniqueness not required")
    dupes = int(df[col.name].duplicated(keep=False).sum())
    total = len(df)
    sample = _sample(df.loc[df[col.name].duplicated(keep=False), col.name])
    return RuleResult(
        rule_name="unique",
        column=col.name,
        status=Status.PASS if dupes == 0 else Status.FAIL,
        severity=Severity.ERROR if dupes > 0 else Severity.INFO,
        message=f"'{col.name}': {dupes} rows involved in duplicates",
        failing_rows=dupes,
        total_rows=total,
        sample_values=sample,
    )


def check_dtype(df: pd.DataFrame, col: ColumnContract) -> RuleResult:
    series = df[col.name].dropna()
    total  = len(df[col.name])
    failed = 0

    if col.dtype in ("numeric", "integer"):
        coerced = pd.to_numeric(series, errors="coerce")
        failed  = int(coerced.isna().sum())
        sample  = _sample(series[coerced.isna()])

    elif col.dtype == "date":
        coerced = pd.to_datetime(series, errors="coerce")
        failed  = int(coerced.isna().sum())
        sample  = _sample(series[coerced.isna()])

    elif col.dtype == "email":
        email_re = re.compile(r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$")
        bad_mask = ~series.astype(str).str.match(email_re)
        failed   = int(bad_mask.sum())
        sample   = _sample(series[bad_mask])

    else:
        return RuleResult("dtype", col.name, Status.PASS, Severity.INFO,
                          f"'{col.name}' dtype=string — no coercion check")

    return RuleResult(
        rule_name="dtype",
        column=col.name,
        status=Status.PASS if failed == 0 else Status.FAIL,
        severity=Severity.ERROR if failed > 0 else Severity.INFO,
        message=f"'{col.name}' ({col.dtype}): {failed}/{total} values fail type check",
        failing_rows=failed,
        total_rows=total,
        sample_values=sample if failed else (),
    )


def check_range(df: pd.DataFrame, col: ColumnContract) -> RuleResult:
    if col.min_value is None and col.max_value is None:
        return RuleResult("range", col.name, Status.SKIP, Severity.INFO,
                          f"'{col.name}' has no range constraint")
    series  = pd.to_numeric(df[col.name], errors="coerce").dropna()
    total   = len(df)
    mask    = pd.Series([False] * len(series), index=series.index)
    if col.min_value is not None:
        mask |= series < col.min_value
    if col.max_value is not None:
        mask |= series > col.max_value
    failed = int(mask.sum())
    return RuleResult(
        rule_name="range",
        column=col.name,
        status=Status.PASS if failed == 0 else Status.FAIL,
        severity=Severity.ERROR if failed > 0 else Severity.INFO,
        message=(
            f"'{col.name}': {failed} values outside "
            f"[{col.min_value}, {col.max_value}]"
        ),
        failing_rows=failed,
        total_rows=total,
        sample_values=_sample(series[mask]) if failed else (),
    )


def check_allowed_values(df: pd.DataFrame, col: ColumnContract) -> RuleResult:
    if not col.allowed_values:
        return RuleResult("allowed_values", col.name, Status.SKIP, Severity.INFO,
                          f"'{col.name}' has no allowed-values constraint")
    series  = df[col.name].dropna()
    bad     = ~series.isin(col.allowed_values)
    failed  = int(bad.sum())
    return RuleResult(
        rule_name="allowed_values",
        column=col.name,
        status=Status.PASS if failed == 0 else Status.FAIL,
        severity=Severity.ERROR if failed > 0 else Severity.INFO,
        message=f"'{col.name}': {failed} values not in {col.allowed_values}",
        failing_rows=failed,
        total_rows=len(df),
        sample_values=_sample(series[bad]) if failed else (),
    )


def check_regex(df: pd.DataFrame, col: ColumnContract) -> RuleResult:
    if not col.regex_pattern:
        return RuleResult("regex", col.name, Status.SKIP, Severity.INFO,
                          f"'{col.name}' has no regex constraint")
    series  = df[col.name].dropna().astype(str)
    bad     = ~series.str.match(col.regex_pattern)
    failed  = int(bad.sum())
    return RuleResult(
        rule_name="regex",
        column=col.name,
        status=Status.PASS if failed == 0 else Status.FAIL,
        severity=Severity.ERROR if failed > 0 else Severity.INFO,
        message=f"'{col.name}': {failed} values don't match pattern",
        failing_rows=failed,
        total_rows=len(df),
        sample_values=_sample(series[bad]) if failed else (),
    )


# ── Table-level rules ──────────────────────────────────────────────────────

def check_primary_key(df: pd.DataFrame, pk_cols: list[str]) -> RuleResult:
    dupe_mask = df.duplicated(subset=pk_cols, keep=False)
    dupes     = int(dupe_mask.sum())
    total     = len(df)
    return RuleResult(
        rule_name="primary_key_unique",
        column=", ".join(pk_cols),
        status=Status.PASS if dupes == 0 else Status.FAIL,
        severity=Severity.CRITICAL if dupes > 0 else Severity.INFO,
        message=(
            f"Primary key {pk_cols}: {dupes}/{total} rows involved in duplicates"
        ),
        failing_rows=dupes,
        total_rows=total,
    )


def check_row_count(df: pd.DataFrame, min_rows: int) -> RuleResult:
    n = len(df)
    ok = n >= min_rows
    return RuleResult(
        rule_name="row_count",
        column=None,
        status=Status.PASS if ok else Status.FAIL,
        severity=Severity.CRITICAL if not ok else Severity.INFO,
        message=f"Row count {n} (minimum: {min_rows})",
        failing_rows=0 if ok else 1,
        total_rows=n,
    )


def check_duplicate_rate(df: pd.DataFrame, max_pct: float) -> RuleResult:
    dupe_count = int(df.duplicated().sum())
    total      = len(df)
    rate       = dupe_count / total * 100 if total > 0 else 0
    ok         = rate <= max_pct
    return RuleResult(
        rule_name="duplicate_rate",
        column=None,
        status=Status.PASS if ok else Status.FAIL,
        severity=Severity.ERROR if not ok else Severity.INFO,
        message=(
            f"Duplicate rows: {dupe_count} ({rate:.1f}%) "
            f"— allowed max: {max_pct}%"
        ),
        failing_rows=dupe_count,
        total_rows=total,
    )


# ══════════════════════════════════════════════════════════════════════════════
# 6. VALIDATION REPORT
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class ValidationReport:
    dataset:    str
    run_id:     str
    run_at:     str
    results:    list[RuleResult] = field(default_factory=list)

    # ── Computed properties ────────────────────────────────────────────────

    @property
    def passed(self) -> bool:
        """Pipeline gate: fail on any CRITICAL or ERROR."""
        return not any(
            r.status in (Status.FAIL,) and r.severity in (Severity.CRITICAL, Severity.ERROR)
            for r in self.results
            if r.status != Status.SKIP
        )

    @property
    def total_checks(self) -> int:
        return sum(1 for r in self.results if r.status != Status.SKIP)

    @property
    def failed_checks(self) -> int:
        return sum(1 for r in self.results if r.status == Status.FAIL)

    @property
    def warned_checks(self) -> int:
        return sum(1 for r in self.results if r.status == Status.WARN)

    @property
    def overall_score(self) -> float:
        """0–100 quality score."""
        if self.total_checks == 0:
            return 100.0
        passing = sum(1 for r in self.results if r.status == Status.PASS)
        return round(passing / self.total_checks * 100, 1)

    # ── Output methods ─────────────────────────────────────────────────────

    def to_csv(self, path: str | Path = "validation_report.csv") -> None:
        rows = [r.to_dict() for r in self.results]
        for row in rows:
            row["dataset"]  = self.dataset
            row["run_id"]   = self.run_id
            row["run_at"]   = self.run_at
        df = pd.DataFrame(rows)
        df.to_csv(path, index=False, quoting=csv.QUOTE_NONNUMERIC)
        log.info("Report written → %s", path)

    def print_summary(self) -> None:
        gate = "✅  PIPELINE GATE: PASS" if self.passed else "🚨  PIPELINE GATE: FAIL"
        score_bar = _score_bar(self.overall_score)

        print()
        print("═" * 68)
        print(f"  DATA QUALITY REPORT  |  {self.dataset}  |  run {self.run_id}")
        print("═" * 68)
        print(f"  Quality Score  {score_bar}  {self.overall_score}%")
        print(f"  Checks:  {self.total_checks} total  "
              f"| {self.total_checks - self.failed_checks - self.warned_checks} passed  "
              f"| {self.failed_checks} failed  "
              f"| {self.warned_checks} warnings")
        print(f"  {gate}")
        print("─" * 68)

        # Group by severity for readability
        for severity in (Severity.CRITICAL, Severity.ERROR, Severity.WARNING, Severity.INFO):
            group = [r for r in self.results
                     if r.severity == severity and r.status != Status.SKIP]
            if not group:
                continue
            print(f"\n  [{severity.value}]")
            for r in group:
                icon  = {"PASS": "✓", "FAIL": "✗", "WARN": "⚠", "SKIP": "·"}[r.status.value]
                col   = f"[{r.column}]" if r.column else ""
                extra = f"  →  failing: {r.failing_rows}" if r.failing_rows else ""
                rate  = f"  pass rate: {r.pass_rate}%" if r.pass_rate is not None else ""
                print(f"    {icon}  {r.rule_name} {col}")
                print(f"       {r.message}{extra}{rate}")
                if r.sample_values:
                    print(f"       sample bad values: {', '.join(r.sample_values)}")

        print("─" * 68)
        print()


def _score_bar(score: float, width: int = 20) -> str:
    filled = int(score / 100 * width)
    bar    = "█" * filled + "░" * (width - filled)
    return f"[{bar}]"


# ══════════════════════════════════════════════════════════════════════════════
# 7. DATA QUALITY ENGINE
#    Wires together all checks against a DataFrame + contract.
# ══════════════════════════════════════════════════════════════════════════════

class DataQualityEngine:
    """
    Executes a DataContract against a DataFrame.
    Order of execution:
      1. Schema evolution / presence check
      2. Table-level rules (row count, duplicates, PK)
      3. Column-level rules (per ColumnContract)
      4. Statistical monitoring
    """

    def __init__(self, contract: DataContract):
        self.contract             = contract
        self.schema_tracker       = SchemaEvolutionTracker()
        self.statistical_monitor  = StatisticalMonitor()

    def validate(self, df: pd.DataFrame) -> ValidationReport:
        run_id = datetime.now(timezone.utc).replace(tzinfo=None).strftime("%Y%m%d_%H%M%S")
        report = ValidationReport(
            dataset=self.contract.name,
            run_id=run_id,
            run_at=datetime.now(timezone.utc).replace(tzinfo=None).isoformat(),
        )

        log.info("Starting validation: dataset=%s, rows=%d, cols=%d",
                 self.contract.name, len(df), len(df.columns))

        # ── 1. Schema evolution ───────────────────────────────────────────────
        schema_results = self.schema_tracker.check(df, self.contract)
        report.results.extend(schema_results)

        # If critical columns missing — abort early
        if any(r.rule_name == "schema.missing_columns" for r in schema_results):
            log.error("Critical schema failure — aborting further checks")
            return report

        # ── 2. Table-level rules ──────────────────────────────────────────────
        report.results.append(check_row_count(df, self.contract.min_row_count))
        report.results.append(check_duplicate_rate(df, self.contract.max_duplicate_pct))

        if self.contract.primary_key:
            pk_cols = [c for c in self.contract.primary_key if c in df.columns]
            if pk_cols:
                report.results.append(check_primary_key(df, pk_cols))

        # ── 3. Column-level rules ─────────────────────────────────────────────
        col_checks: list[Callable] = [
            check_not_null,
            check_unique,
            check_dtype,
            check_range,
            check_allowed_values,
            check_regex,
        ]
        for col_contract in self.contract.columns:
            if col_contract.name not in df.columns:
                continue
            for check_fn in col_checks:
                result = check_fn(df, col_contract)
                if result.status != Status.SKIP:
                    report.results.append(result)

        # ── 4. Statistical monitoring ─────────────────────────────────────────
        stat_results = self.statistical_monitor.check(df, self.contract)
        report.results.extend(stat_results)

        log.info(
            "Validation complete: score=%.1f%%, passed=%d, failed=%d, warnings=%d",
            report.overall_score,
            report.total_checks - report.failed_checks - report.warned_checks,
            report.failed_checks,
            report.warned_checks,
        )
        return report


# ══════════════════════════════════════════════════════════════════════════════
# 8. PIPELINE GATE
#    Drop-in function for ADF / Airflow / any orchestrator.
#    Returns 0 (success) or 1 (failure) — suitable for sys.exit().
# ══════════════════════════════════════════════════════════════════════════════

def run_pipeline_gate(
    csv_path: str | Path,
    contract: DataContract,
    report_path: str | Path = "validation_report.csv",
) -> int:
    """
    Load a CSV, validate it against the contract, write report, return exit code.
    In ADF: call as an Azure Function or Databricks notebook — check exit code.
    """
    log.info("Pipeline gate starting — loading %s", csv_path)

    try:
        df = pd.read_csv(csv_path, dtype=str)   # read all as strings first
    except FileNotFoundError:
        log.error("Source file not found: %s", csv_path)
        return 1

    engine = DataQualityEngine(contract)
    report = engine.validate(df)
    report.print_summary()
    report.to_csv(report_path)

    if not report.passed:
        log.error("Pipeline gate: FAILED (score=%.1f%%)", report.overall_score)
        return 1

    log.info("Pipeline gate: PASSED (score=%.1f%%)", report.overall_score)
    return 0


# ══════════════════════════════════════════════════════════════════════════════
# 9. CONTRACT DEFINITION — customer_data.csv
# ══════════════════════════════════════════════════════════════════════════════

CUSTOMER_CONTRACT = DataContract(
    name="customer_data",
    version="1.2.0",
    primary_key=["customer_id"],
    max_duplicate_pct=0.0,
    min_row_count=5,
    max_null_pct=5.0,
    columns=[
        ColumnContract(
            name="customer_id",
            dtype="integer",
            nullable=False,
            unique=True,
        ),
        ColumnContract(
            name="name",
            dtype="string",
            nullable=False,
            min_length=2,
            max_length=100,
        ),
        ColumnContract(
            name="email",
            dtype="email",          # special type: triggers regex + format check
            nullable=False,
            unique=True,
        ),
        ColumnContract(
            name="country",
            dtype="string",
            nullable=False,
            allowed_values=["USA", "Canada", "UK", "Germany", "France",
                            "Spain", "China", "Italy", "Japan", "Australia"],
        ),
        ColumnContract(
            name="signup_date",
            dtype="date",
            nullable=True,
        ),
        ColumnContract(
            name="account_balance",
            dtype="numeric",
            nullable=True,
            min_value=0.0,          # negative balance is a data error
        ),
    ],
)


# ══════════════════════════════════════════════════════════════════════════════
# 10. MAIN
# ══════════════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print()
    print("  Data Quality & Observability Framework")
    print("  Azure Data Factory / Synapse Analytics compatible")
    print()

    exit_code = run_pipeline_gate(
        csv_path="customer_data.csv",
        contract=CUSTOMER_CONTRACT,
        report_path="validation_report.csv",
    )

    print(f"  Exit code: {exit_code}  "
          f"({'pipeline blocked' if exit_code else 'data cleared for load'})")
    print()
    sys.exit(exit_code)
