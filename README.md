# 🛍️Voice of Customer: Amazon Reviews Lakehouse Pipeline

<div align="center">

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2-00ADD8?style=for-the-badge)
![Azure](https://img.shields.io/badge/Azure_Databricks-Ready-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
[![CI](https://github.com/SiyaMathe/voice-of-customer-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/SiyaMathe/voice-of-customer-pipeline/actions/workflows/ci.yml)

**Batch lakehouse pipeline, validated end to end on 701,528 Amazon reviews**  
*Medallion Architecture · Delta Lake · Idempotent Upserts · Automated Data Quality · Full Data Lineage*


</div>

---


## ✅ Verified Pipeline Run

> This pipeline has been fully executed locally against the real, public McAuley-Lab Amazon Reviews 2023 dataset.  
> Results below are from batch `a2e6abba14fe4847af517640f9357f27` — 2026-12-13.

```
Bronze ingested : 701,528 records   (48s)
Silver upserted : 694,252 records   (89s)  ← MERGE INTO on (asin, user_id, timestamp)
Deduplicated    :   7,276 records          ← repeated reviews in the source data
Quality gate    : 5/5 checks passed (57s)  ← pipeline halts on any ERROR failure
Gold (daily)    :   9,436 rows     (223s)  ← daily_sentiment_by_category
Gold (health)   : 115,709 products         ← product_health_scores
Quarantine      :       0 records          ← 100% schema-valid data
Metadata match  :    100% of reviews       ← every Silver row has product metadata
Total wall time :  ~11m 22s for the whole notebook (single local machine, Spark 3.5.3)
```

**Idempotency, checked on real data:** Silver has been re-run through `MERGE INTO` four times. Each run inserted 0 rows and updated 694,252, and the table stayed at 694,252 rows with every merge key unique.

**Audit log — queryable by batch_id across sessions:**

| Step | Status | Records | Duration |
|---|---|---|---|
| BRONZE_INGEST | SUCCESS | 701,528 | 48s |
| SILVER_TRANSFORM | SUCCESS | 694,252 | 89s |
| QUALITY_GATE_SILVER | SUCCESS | — | 57s |
| GOLD_TRANSFORM | SUCCESS | 125,145 | 223s |
| PIPELINE_END | SUCCESS | — | 0s |

**Lineage graph — 4 hops, fully recorded in `audit.data_lineage`:**
```
raw/amazon_reviews_parquet
    → bronze/amazon_reviews            [BronzeWriter      | 701,528 → 701,528]
    → silver/amazon_reviews_cleaned    [SilverTransformer | 701,528 → 694,252]
    → gold/daily_sentiment_by_category [GoldTransformer   | 694,252 →   9,436]
    → gold/product_health_scores       [GoldTransformer   | 694,252 → 115,709]
```

---

## 📐 Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                     McAuley-Lab Amazon Reviews 2023                       │
│               All_Beauty · 701,528 validated records · Parquet            │
└───────────────────────────────┬──────────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   Schema-Resilient     │  Runtime type detection:
                    │   AmazonReviewsLoader  │  INT64 rating  → double cast
                    │   + Quarantine Routing │  TIMESTAMP_NTZ → epoch ms
                    └───────────┬───────────┘  metadata keyed by parent_asin
                                │  _source_file · _ingestion_timestamp · _batch_id
                    ┌───────────▼───────────┐
                    │       BRONZE           │  Immutable · Append-only
                    │   Delta Lakehouse      │  Partitioned by ingest_date
                    │   Time Travel enabled  │  Version history: 30 days
                    └───────────┬───────────┘
                                │
              ┌─────────────────▼─────────────────┐
              │         SilverTransformer           │
              │  ┌─────────────────────────────┐   │
              │  │  Distributed Text Clean      │   │  Native Spark expressions
              │  │  (no UDFs — JVM native)      │   │  HTML strip, lowercase,
              │  └──────────────┬──────────────┘   │  whitespace normalise
              │                 │                   │
              │  ┌─────────────▼──────────────┐   │
              │  │  Salted Broadcast Join       │   │  parent_asin join, salted
              │  │  with Product Metadata       │   │  Adaptive bucket sizing +
              │  └──────────────┬──────────────┘   │  zero-shuffle broadcast
              │                 │                   │
              │  ┌─────────────▼──────────────┐   │
              │  │  Feature Engineering         │   │  sentiment_score, review_date
              │  │  + Checkpoint + Lineage      │   │  review_length, is_verified_int
              │  └─────────────────────────────┘   │  df.checkpoint() → plan reset
              └─────────────────┬─────────────────┘
                                │  Idempotent MERGE INTO
                    ┌───────────▼───────────┐      (asin + user_id + timestamp)
                    │       SILVER           │  Cleaned · Enriched · Lineage-tagged
                    │   Delta Lakehouse      │  One row per merge key · Re-run safe
                    └───────┬───────┬───────┘
                            │       │
              ┌─────────────▼─┐  ┌─▼──────────────────┐
              │  Data Quality  │  │   GoldTransformer    │
              │  Gate — 5/5   │  │   Window Functions   │
              │  checks passed │  │   90d rolling avg    │
              └───────────────┘  │   30d review velocity │
                                 └──┬──────────┬─────────┘
                          ┌─────────▼──┐  ┌────▼───────────────┐
                          │GOLD: Daily │  │GOLD: Product       │
                          │Sentiment   │  │Health Scores       │
                          │9,436 rows  │  │115,709 products    │
                          └────────────┘  └────────────────────┘
                                │                    │
                          ┌─────▼────────────────────▼──────┐
                          │   Power BI · Downstream ML       │
                          │   Analytical Platforms           │
                          └──────────────────────────────────┘

  Audit trail   → audit.job_run_log        (every step, every run, permanent)
  Lineage graph → audit.data_lineage       (full hop-by-hop traceability)
  Quarantine    → audit.quarantine_records (schema-violating records isolated)
```


---

## 🏗️ Project Structure

```
voice_of_customer_pipeline/
│
├── config/
│   └── pipeline_config.yaml          # ALL pipeline behaviour driven from here.
│                                     # No hardcoded paths, schemas, or thresholds
│                                     # anywhere in the codebase.
│
├── notebooks/
│   ├── 01_voc_pipeline_main.ipynb    # Main orchestration layer (Databricks/Jupyter)
│   │                                 # Clean cells — zero business logic
│   └── pipeline_run_evaluation.md    # Comprehensive cell-by-cell run analysis
│
├── src/                              # Modular library — unit-testable, version-controlled
│   ├── base.py                       # Abstract interfaces: BaseLoader, BaseTransformer
│   │                                 # BaseTransformer auto-injects 6 lineage columns
│   ├── ingestion/
│   │   ├── loader.py                 # AmazonReviewsLoader (schema-resilient, quarantine)
│   │   │                            # ProductMetadataLoader (pandas bridge, dedup cols)
│   │   └── bronze_writer.py          # Append-only Bronze Delta writer + time travel
│   ├── processing/
│   │   ├── silver_transformer.py     # Salting · Broadcast Join · Checkpoint · MERGE INTO
│   │   └── gold_transformer.py       # Window aggregations · Composite health score
│   ├── quality/
│   │   └── validator.py              # Automated data contracts (Great Expectations style)
│   ├── lineage/
│   │   └── tracker.py                # Hop-by-hop lineage graph recorder
│   └── utils/
│       ├── catalog.py                # Re-registers audit tables in new sessions
│       ├── config_loader.py          # YAML loader + _project_root path injection
│       ├── spark_session.py          # Config-driven SparkSession factory (-Xss4m fix)
│       └── logger.py                 # Dual-output audit logger (console + Delta table)
│
├── tests/                              # 71 tests
│   ├── conftest.py                     # Shared Delta-enabled local SparkSession
│   ├── test_ingestion/
│   │   ├── test_loader_config.py       # 8 tests: path resolution, salting, contracts
│   │   └── test_sanitise_columns.py    # 4 tests: snake_case + duplicate column names
│   ├── test_processing/
│   │   ├── test_silver_transformer.py  # 19 tests: text, features, lineage, MERGE, join
│   │   └── test_gold_transformer.py    # 15 tests: daily sentiment, health scores, windows
│   ├── test_quality/
│   │   ├── test_validator.py           # 5 tests: pass/fail/warning contract behaviour
│   │   └── test_quality_report.py      # 7 tests: report aggregation + dispatch
│   └── test_utils/
│       ├── test_catalog.py             # 4 tests: audit tables survive new sessions
│       └── test_config_loader.py       # 9 tests: config load/validate, path injection
│
├── docs/
│   └── data_acquisition.md           # Dataset download instructions
│
├── .github/workflows/ci.yml          # Lint + Type Check → Unit Tests → Config Validation
├── mypy.ini                          # Static type checking config
└── requirements.txt
```



---

## 🔑 Engineering Patterns Implemented

| Pattern | Implementation | File |
|---|---|---|
| **Metadata-Driven Ingestion** | All behaviour from YAML config — zero hardcoding in code | `config/pipeline_config.yaml` |
| **Schema-Resilient Loading** | Runtime dtype detection; post-read casting (INT64, TIMESTAMP_NTZ) | `src/ingestion/loader.py` |
| **Schema Enforcement + Quarantine** | Invalid rows routed to `audit.quarantine_records` instead of crashing | `src/ingestion/loader.py` |
| **Pandas Bridge Pattern** | Duplicate-column Parquet files read via pandas to bypass JVM rejection | `src/ingestion/loader.py` |
| **Salting for Skew Mitigation** | Adaptive bucket salt on `asin` — 5 local, 50 on Databricks | `src/processing/silver_transformer.py` |
| **Broadcast Join** | Product metadata broadcast to eliminate shuffle entirely | `src/processing/silver_transformer.py` |
| **Query Plan Checkpointing** | `df.checkpoint(eager=True)` truncates deep plan before Delta write | `src/processing/silver_transformer.py` |
| **Idempotent MERGE INTO** | Run pipeline twice → identical result, zero duplicates | `src/processing/silver_transformer.py` |
| **Interface-Based Design** | `BaseLoader` + `BaseTransformer` ABCs — swap storage without touching notebook | `src/base.py` |
| **Automatic Lineage Injection** | 6 lineage columns auto-attached by `BaseTransformer` at every hop | `src/base.py` |
| **Data Quality Contracts** | Pipeline halts on ERROR-severity failures; Gold never sees bad data | `src/quality/validator.py` |
| **Structured Audit Logging** | Every step written to `audit.job_run_log` Delta table permanently | `src/utils/logger.py` |
| **Data Lineage Graph** | Full hop-by-hop lineage in `audit.data_lineage` (Purview compatible) | `src/lineage/tracker.py` |
| **Delta Time Travel** | Bronze compared before and after each run via `versionAsOf` | `notebooks/01_voc_pipeline_main.ipynb` |
| **Window Function Aggregations** | 90d rolling sentiment + 30d review velocity without full groupBy shuffle | `src/processing/gold_transformer.py` |
| **Partition Tuning** | `shuffle_partitions=400` for ~128MB/partition at 700K+ records | `config/pipeline_config.yaml` |
| **Adaptive Query Execution** | AQE enabled for dynamic skew join optimisation | `src/utils/spark_session.py` |
| **Project-Root Path Injection** | `ConfigLoader` injects `_project_root` so all paths resolve from any working directory | `src/utils/config_loader.py` |
| **Hybrid Notebook-Library** | Notebook is a clean orchestrator; all logic lives in unit-testable `src/` | Architecture-wide |
| **CI/CD Pipeline** | Lint (ruff, black) + Type Check (mypy) → Unit Tests (pytest + coverage) → Config Validation on every PR | `.github/workflows/ci.yml` |


---

## 🐛 Bugs Encountered & Resolved on Real Data

This pipeline was developed iteratively against the real McAuley-Lab Amazon Reviews 2023 dataset. Every issue below was encountered during live execution and resolved with a production-grade engineering solution — not a workaround.

---

### Bug 1 — `rating` stored as INT64, not double
**Error:** `Parquet column cannot be converted: [rating] Expected: double, Found: INT64`

**Root cause:** The Amazon Reviews 2023 Parquet file physically stores `rating` as `INT64`. Passing `DoubleType()` as an enforced schema at read time causes Spark\'s vectorised Parquet reader to fail at scan time — it cannot coerce `INT64 → double` at the JVM level.

**Fix:** Remove `.schema()` enforcement at read time. Read with schema inference, then cast `rating` to double post-read.
```python
df_raw = spark.read.parquet(source_path)
df_raw = df_raw.withColumn("rating", F.col("rating").cast("double"))
```

---

### Bug 2 — `timestamp` stored as TIMESTAMP_NTZ, not long
**Error:** `Cannot resolve "CAST(timestamp AS BIGINT)": cannot cast "TIMESTAMP_NTZ" to "BIGINT"`

**Root cause:** The dataset stores `timestamp` as `TIMESTAMP_NTZ`. Spark has a hard rule — `TIMESTAMP_NTZ → BIGINT` is not a valid direct cast.

**Fix:** Runtime dtype introspection. If the column is a timestamp type, use `unix_timestamp()` to extract epoch seconds then multiply by 1000 for milliseconds.
```python
ts_type = str(dict(df_raw.dtypes).get("timestamp", ""))
if "timestamp" in ts_type.lower():
    df_raw = df_raw.withColumn(
        "timestamp",
        (F.unix_timestamp(F.col("timestamp")) * 1000).cast("long"),
    )
```

---

### Bug 3 — Duplicate column names in metadata Parquet
**Error:** `AnalysisException: [COLUMN_ALREADY_EXISTS] The column "assembly required" already exists`

**Root cause:** The metadata Parquet file physically contains duplicate column names. Spark\'s JVM Parquet scanner rejects the file before returning a DataFrame — the error fires inside `spark.read.parquet()` before any Python code runs.

**Fix:** Pandas bridge pattern. pandas\' pyarrow-backed reader does not enforce unique column names. Read via pandas, de-duplicate and sanitise to snake_case, then convert to Spark.
```python
pdf = pd.read_parquet(source_path)
# De-duplicate columns, sanitise to snake_case, select needed cols only
df = spark.createDataFrame(pdf)
```

---

### Bug 4 — Metadata join key `asin` absent from metadata file
**Error:** `[UNRESOLVED_USING_COLUMN_FOR_JOIN] USING column "asin" cannot be resolved on the right side`

**Root cause:** The All_Beauty metadata export uses `parent_asin` as its primary product identifier, not `asin`. The column the Silver join depended on did not exist after loading.

**Fix:** Join on the metadata's natural key. Metadata keyed by `parent_asin` is joined to each review's `parent_asin`, so reviews of product variants still find their product (see Bug 14). If the metadata has neither key, the join is skipped and metadata columns are filled with nulls rather than crashing.
```python
meta_key = "asin" if "asin" in df_metadata.columns else "parent_asin"
df_reviews = df_reviews.withColumn("_meta_key", F.col(meta_key))
```

---

### Bug 5 — Ambiguous `_source_file` reference after broadcast join
**Error:** `[AMBIGUOUS_REFERENCE] Reference "_source_file" is ambiguous, could be: ["_source_file", "_source_file"]`

**Root cause:** Both the reviews and metadata DataFrames carried `_source_file` and `_ingestion_timestamp` lineage columns added by their loaders. After the join, both sets existed with identical names.

**Fix:** Drop metadata lineage columns before the join. The reviews lineage columns are authoritative.
```python
for col in ["_source_file", "_ingestion_timestamp"]:
    if col in df_metadata.columns:
        df_metadata = df_metadata.drop(col)
```

---

### Bug 6 — Ambiguous `title` column after broadcast join
**Error:** `[AMBIGUOUS_REFERENCE] Reference "title" is ambiguous`

**Root cause:** Both the reviews DataFrame (review title) and metadata DataFrame (product title) have a column named `title`. After the join both exist with the same name.

**Fix:** Pre-rename the metadata `title` column to `product_title_meta` before the join. Use existence-checked `_safe_col()` selectors in the schema output step.
```python
if "title" in df_metadata.columns:
    df_metadata = df_metadata.withColumnRenamed("title", "product_title_meta")
```

---

### Bug 7 — JVM StackOverflowError during Silver Delta write
**Error:** `java.lang.StackOverflowError` at `TaskMemoryManager.allocatePage` during `.save()`

**Root cause:** After 8 chained transformation layers, the Spark logical plan was deeply nested. The JVM query planner performs recursive analysis of this plan before execution. On a local JVM with the default 512KB stack, the recursive analyser ran out of stack frames during `.save()` plan compilation. The salting explode (`F.array([F.lit(i) for i in range(50)])`) contributed 50 additional nested literal nodes.

**Fix — Three-layer solution:**

1. Checkpoint before write — resets the plan to depth 1:
```python
spark.sparkContext.setCheckpointDir(checkpoint_dir)
df_silver = df_silver.checkpoint(eager=True)
```

2. Adaptive salt bucket sizing — reduces plan depth on local:
```python
self.salt_buckets = 5 if is_local else 50
```

3. Increase JVM stack size:
```python
.config("spark.driver.extraJavaOptions", "-Xss4m")
```

---

### Bug 8 — Time Travel `DESCRIBE HISTORY` fails with relative path
**Error:** `[TABLE_OR_VIEW_NOT_FOUND] The table or view "delta"."data/lakehouse/bronze/amazon_reviews" cannot be found`

**Root cause:** `spark.sql(f"DESCRIBE HISTORY delta.\`{path}\`")` with a relative path causes the SQL parser to interpret `delta` as a catalog name and the path as a table identifier — meaningless on a local filesystem.

**Fix:** Use `DeltaTable.forPath(spark, absolute_path).history()` instead. The Python API resolves filesystem paths correctly; the SQL string interpolation does not.
```python
bronze_path = str(Path(project_root) / config["layers"]["bronze"]["path"])
DeltaTable.forPath(spark, bronze_path).history().show()
```

---

### Bug 9 — All data paths broken when notebook runs from `notebooks/` subdirectory
**Error:** `FileNotFoundError: data/raw/amazon_reviews/All_Beauty.parquet` (resolving as `notebooks/data/raw/...`)

**Root cause:** Config paths are relative to the project root. When a notebook runs from `notebooks/`, Python\'s working directory is `notebooks/`, so all relative paths resolve incorrectly.

**Fix:** `ConfigLoader.load()` injects the absolute project root (`_project_root`) into the config dict. Every class that handles paths resolves them as `Path(project_root) / relative_path`.
```python
config["_project_root"] = str(config_path.resolve().parent.parent)
# Applied in: AmazonReviewsLoader, ProductMetadataLoader,
#             BronzeWriter, SilverTransformer, GoldTransformer
```

---

### Bug 10 — Rolling windows silently covered all time
**Symptom:** `rolling_90d_sentiment` equalled the all-time average and `review_velocity_30d` equalled the all-time review count.

**Root cause:** The windows ordered by `review_date.cast("long")`. Casting a `DateType` to long returns NULL in Spark 3.x, so every row was a peer and each "90-day" window covered the whole partition. The snapshot then used `last()` after a `groupBy`, which has no guaranteed order.

**Fix:** Order by days since epoch with day-based ranges, and take the snapshot with `max_by(..., review_date)`.
```python
day_number = F.datediff(F.col("review_date"), F.lit("1970-01-01"))
Window.partitionBy("asin").orderBy(day_number).rangeBetween(-90, 0)
```

---

### Bug 11 — `MERGE INTO` failed on every re-run
**Error:** `[DELTA_MERGE_UNRESOLVED_EXPRESSION] Cannot resolve target.timestamp in search condition`

**Root cause:** `timestamp` is a MERGE key but was dropped from the Silver schema. The first run never merges (it creates the table), so the bug only appeared on the second run. The source also repeats 7,276 reviews under the same `(asin, user_id, timestamp)`, which would make MERGE fail on multiple source matches.

**Fix:** Keep `timestamp` in Silver and keep one row per merge key, chosen deterministically (most helpful votes first). A unit test now runs the upsert twice against a temporary Delta table.

---

### Bug 12 — Audit log stopped recording after the first session
**Symptom:** `audit.job_run_log` held rows only from the very first run; later runs logged nothing, with no error.

**Root cause:** Spark's local in-memory catalog forgets table definitions when a session ends, but the Delta files stay in the warehouse. The next `saveAsTable(mode="append")` refuses to create a table over a non-empty location, and audit writes are deliberately non-fatal, so the failure was swallowed.

**Fix:** When the audit logger and lineage tracker start, re-register any warehouse Delta table the catalog has forgotten (`CREATE TABLE ... USING DELTA LOCATION`).

---

### Bug 13 — `OutOfMemoryError` during Silver `MERGE INTO`
**Error:** `java.lang.OutOfMemoryError: Java heap space`

**Root cause:** In local mode every task runs inside the driver JVM, which defaults to a 1g heap.

**Fix:** `spark.driver.memory` is set from `spark.local_driver_memory` (default `4g`) in the SparkSession builder, the only place it takes effect because it must be set before the JVM starts.

---

### Bug 14 — 90.9% of Silver rows had no product metadata
**Symptom:** Product titles and categories were NULL for 630,788 of 694,252 Silver rows, and the same product appeared twice in Gold, once with metadata and once without.

**Root cause:** Two problems in the salted join. The loader salted reviews from `[0, 50)` while local mode exploded metadata into only `[0, 5)`, so most salts never matched. And the metadata (keyed by `parent_asin`) was matched against each review's own `asin`, missing every review of a product variant.

**Fix:** Silver salts the reviews itself with the same bucket count it uses for the metadata, from a hash of the review identity, and joins `parent_asin` to `parent_asin`. Every Silver row now has product metadata.

---

### Bug 15 — Time travel to version 0 stopped working
**Error:** `Cannot time travel Delta table to version 0. Available versions: [10, 12]`

**Root cause:** Delta removes log entries older than `delta.logRetentionDuration` (30 days), so the oldest reachable version moves forward over time. The demo assumed version 0 would always exist.

**Fix:** The demo compares Bronze before and after the current run, using the version just before this run's write.

---

## 📊 Verified Gold Layer Output (Actual Run)

> **How `sentiment_score` is derived:** the star rating rescaled to 0–1, `(rating − 1) / 4`. The review text is cleaned at scale in Silver (HTML stripped, lowercased, whitespace normalised with native Spark functions), so a text-based sentiment model can replace this score as a next step.

### `gold/daily_sentiment_by_category` — 9,436 rows
Two categories come from the product metadata: **All Beauty** (687,165 reviews over 6,562 days) and **Premium Beauty** (7,087 reviews over 2,874 days). The busiest days:

| review_date | product_category | total_reviews | avg_sentiment | avg_rating | verified_review_pct | positive_review_pct |
|---|---|---|---|---|---|---|
| 2021-03-01 | All Beauty | 512 | 0.7085 | 3.83 | 0.9336 | 0.6836 |
| 2020-08-18 | All Beauty | 508 | 0.7598 | 4.04 | 0.9016 | 0.7441 |
| 2021-02-24 | All Beauty | 506 | 0.7372 | 3.95 | 0.9289 | 0.7174 |

### `gold/product_health_scores` — 115,709 products
| asin | product_title | total_reviews | avg_rating | rolling_90d_sentiment | composite_health_score |
|---|---|---|---|---|---|
| B0B3Y5ST1C | irreshine Crystal Hair Eraser for Hair Removal | 19 | 4.97 | 0.9924 | 0.9381 |
| B0CB2Y66H2 | Zydeco Chop Chop Cajun Seasoning Base, 8 Ounce Resealable Bags | 10 | 5.0 | 1.0 | 0.9347 |
| B07STDZ44B | FOXIVO FreshFace Makeup Remover Cloth - 5 Piece | 11 | 5.0 | 1.0 | 0.9301 |

Product titles are shortened. Every product in the table has metadata.

---



## 🚀 Quick Start

### 1. Install Dependencies
```bash
git clone https://github.com/SiyaMathe/voice-of-customer-pipeline.git
cd voice-of-customer-pipeline
pip install -r requirements.txt
```

### 2. Download the Dataset
```python
# Run this once — downloads ~1.2M Amazon Beauty reviews
from datasets import load_dataset

dataset = load_dataset(
    "McAuley-Lab/Amazon-Reviews-2023",
    "raw_review_All_Beauty",
    split="full",
    trust_remote_code=True,
)
dataset.to_parquet("data/raw/amazon_reviews/All_Beauty.parquet")
```
See [`docs/data_acquisition.md`](docs/data_acquisition.md) for full instructions.

### 3. Run Tests
```bash
pytest tests/ -v --cov=src
mypy            # static type check (config in mypy.ini)
```

### 4. Run the Pipeline
```bash
# Open the main notebook
jupyter notebook notebooks/01_voc_pipeline_main.ipynb
# Execute all cells in order
```

### 5. Deploy to Databricks
1. Upload the `src/` directory to your Databricks workspace
2. Update `config/pipeline_config.yaml` with your ADLS paths
3. Import `notebooks/01_voc_pipeline_main.ipynb` into Databricks
4. Run on a cluster with Delta Lake support (DBR 14.3+ recommended)

---

## 🔍 Auditability Demo

```python
# Prove what happened six months later
spark.table("audit.job_run_log") \
    .filter(f"batch_id = '{batch_id}'") \
    .select("step_name", "status", "record_count", "duration_seconds") \
    .show()

# Full data lineage: trace any Gold record back to its source file
spark.table("audit.data_lineage") \
    .filter(f"batch_id = '{batch_id}'") \
    .show()

# Time travel: what did Bronze look like before the last run?
history = DeltaTable.forPath(spark, bronze_path).history()
last_write = history.filter("operation = 'WRITE'").agg({"version": "max"}).first()[0]
spark.read.format("delta").option("versionAsOf", last_write - 1) \
    .load(bronze_path) \
    .count()
```

---

## 📡 Dataset

**McAuley-Lab Amazon Reviews 2023**  
- **Source**: https://amazon-reviews-2023.github.io/  
- **Paper**: "Towards Trustworthy Multi-Modal Foundation Models for E-commerce" (He et al., 2023)  
- **All_Beauty category**: ~1.2M reviews, 2000–2023  
- **License**: Amazon Customer Reviews Dataset License Agreement  

---

## 👤 Author

**Siyabulela Mathe**  
Cloud Data Engineer | Azure Databricks | PySpark | Delta Lake  
*Former Cloud Data Engineer at Mercedes-Benz South Africa (MRS @ IT HUB)*  

[![GitHub](https://img.shields.io/badge/GitHub-SiyaMathe-181717?style=flat&logo=github)](https://github.com/SiyaMathe)
