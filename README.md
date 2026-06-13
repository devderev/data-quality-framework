# Data Quality & Observability Framework

> *"Your pipeline succeeded last night. Your data was wrong."*  
> This framework exists to catch that.

---

## The Problem

Azure Data Factory pipelines report **SUCCESS** even when:

- A supplier sends a file with duplicate customer IDs
- A schema change quietly drops the `email` column
- Account balances go negative due to an upstream bug
- Invalid emails slip through and corrupt the marketing system
- Null rates in `country` creep from 0% to 12% over 30 days

By the time the business notices, weeks of bad data are in production.

---

## What This Framework Does

```
customer_data.csv  ──►  Data Contract  ──►  Quality Engine  ──►  Pipeline Gate
                                                  │
                              ┌───────────────────┼───────────────────┐
                              ▼                   ▼                   ▼
                      Schema Evolution    Statistical Monitor   Column Rules
                      (drift detection)  (anomaly detection)   (nulls, types,
                      (fingerprinting)   (mean/std Z-score)     dupes, range)
                              │                   │                   │
                              └───────────────────┼───────────────────┘
                                                  ▼
                                         validation_report.csv
                                         (machine-readable audit trail)
                                                  │
                                         EXIT 0 (pass) or EXIT 1 (block)
```

The exit code integrates directly with ADF Web Activity, Databricks `dbutils.notebook.exit()`, or Airflow `BashOperator`.

---

## Defects in the Sample Dataset

`customer_data.csv` contains real-world problems found in production pipelines:

| Row | Defect | Type |
|-----|--------|------|
| `customer_id=2` (×2) | Duplicate primary key | CRITICAL |
| `customer_id=3` | Missing email | ERROR |
| `customer_id=4` | `invalid-email` format | ERROR |
| `customer_id=6` | `not-a-date` in signup_date | ERROR |
| `customer_id=7` | Missing name | ERROR |
| `customer_id=8` | Missing country | ERROR |
| `customer_id=8` | Negative account balance | ERROR |
| `customer_id=10` | Malformed email `james@` | ERROR |
| `account_balance` | 9% null rate (threshold: 5%) | WARNING |

Run it and watch the framework catch every one:

```bash
pip install pandas==2.2.2 numpy==2.0.2
python data_quality_framework.py
```

Expected output:
```
  Quality Score  [█████████░░░░░░░░░░░]  47.4%
  Checks:  19 total  | 9 passed  | 9 failed  | 1 warnings
  🚨  PIPELINE GATE: FAIL
```

---

## Architecture

### `DataContract`
The spec. Define what "valid" looks like — not in code, but as a **declared contract** that schema owners sign off on. Version-controlled. Fingerprinted.

```python
CUSTOMER_CONTRACT = DataContract(
    name="customer_data",
    version="1.2.0",
    primary_key=["customer_id"],
    max_duplicate_pct=0.0,
    columns=[
        ColumnContract(name="email",   dtype="email",   nullable=False, unique=True),
        ColumnContract(name="country", dtype="string",  allowed_values=["USA", "UK", ...]),
        ColumnContract(name="account_balance", dtype="numeric", min_value=0.0),
    ],
)
```

### `SchemaEvolutionTracker`
Persists a SHA-256 fingerprint of column names + types between runs. Raises `WARNING` when the schema drifts — before the pipeline silently drops data.

```
First run:   fingerprint db6881d4 recorded ✓
Second run:  fingerprint db6881d4 stable   ✓  
Third run:   fingerprint a4f29c11 CHANGED  ⚠  → schema drift alert
```

### `StatisticalMonitor`
Tracks mean, std, null rate, zero rate per numeric column. Uses a Z-score threshold (default: 3σ) to catch statistical anomalies — the kind that appear when upstream systems change calculation logic.

### Severity Model

| Severity | Meaning | Pipeline action |
|----------|---------|-----------------|
| CRITICAL | Data integrity at risk (duplicate PK, missing columns) | Block immediately |
| ERROR | Column-level failures (bad type, null, invalid value) | Block load |
| WARNING | Degraded quality (drift, null rate creep) | Alert, allow through |
| INFO | Observation (baseline recorded, pass) | Log only |

### `run_pipeline_gate()`
One function. Call it from anywhere:

```python
exit_code = run_pipeline_gate(
    csv_path="customer_data.csv",
    contract=CUSTOMER_CONTRACT,
    report_path="validation_report.csv",
)
# 0 = clear to load | 1 = blocked
```

---

## Output: `validation_report.csv`

Every run writes a structured CSV — queryable in Azure Monitor, Log Analytics, or a simple SQL table:

```
rule_name,column,status,severity,message,failing_rows,total_rows,pass_rate_pct,sample_failing_values
primary_key_unique,customer_id,FAIL,CRITICAL,"Primary key: 2/11 rows...",2,11,81.82,
dtype,email,FAIL,ERROR,"2/11 values fail type check",2,11,81.82,"invalid-email | james@"
stats.null_rate,account_balance,WARN,WARNING,"null rate 9.09% exceeds threshold 5.0%",0,0,,
schema.baseline_recorded,,PASS,INFO,"First run — schema baseline recorded",0,0,,
```

---

## Why This Matters for Azure Data Factory

| ADF Problem | Framework Solution |
|-------------|-------------------|
| ADF has no native data validation | Pre-load gate blocks bad data |
| Schema changes break downstream consumers | Fingerprint drift detection |
| Silent null creep over weeks | Statistical monitor with history |
| No audit trail of what was checked | Structured CSV report per run |
| Hard to debug *which* rows failed | Sample bad values in every result |

---

## Design Principles

**Zero hidden state.** Every check produces a `RuleResult` — immutable, serialisable, comparable across runs.

**Contracts over configuration.** Quality rules are declared as a `DataContract`, not scattered through pipeline code. When the contract changes, the version bumps.

**Fail loud at the gate, not silently downstream.** EXIT 1 before touching the warehouse is better than discovering corrupt data in a BI report.

**Observable by default.** Schema history and statistical baselines are written to sidecar JSON files — pick them up with any monitoring tool.

---

## Extending the Framework

Adding a new check takes 10 lines:

```python
def check_phone_format(df: pd.DataFrame, col: ColumnContract) -> RuleResult:
    series = df[col.name].dropna().astype(str)
    bad    = ~series.str.match(r"^\+?[\d\s\-\(\)]{7,15}$")
    failed = int(bad.sum())
    return RuleResult(
        rule_name="phone_format",
        column=col.name,
        status=Status.PASS if failed == 0 else Status.FAIL,
        severity=Severity.ERROR if failed > 0 else Severity.INFO,
        message=f"'{col.name}': {failed} invalid phone numbers",
        failing_rows=failed,
        total_rows=len(df),
        sample_values=_sample(series[bad]) if failed else (),
    )
```

---

## Files

```
data-quality-framework/
├── data_quality_framework.py   # Full framework: contract, engine, monitors, gate
├── customer_data.csv           # Sample dataset with 9 intentional defects
├── validation_report.csv       # Generated on run (machine-readable audit trail)
└── requirements.txt            # pandas + numpy only
```

---

*Built to demonstrate production data engineering maturity: contracts, observability, schema evolution, statistical monitoring — not just another ETL pipeline.*
