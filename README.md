# 🛍️ Voice of Customer — Real-Time Amazon Reviews Data Pipeline

<div align="center">

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2-00ADD8?style=for-the-badge)
![Azure](https://img.shields.io/badge/Azure_Databricks-Ready-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![CI](https://img.shields.io/badge/CI%2FCD-GitHub_Actions-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-pytest-0A9EDC?style=for-the-badge&logo=pytest&logoColor=white)

**Enterprise-grade data engineering pipeline processing 1.2M+ Amazon Reviews**  
*Medallion Architecture · Delta Lake · Idempotent Upserts · Automated Data Quality · Full Data Lineage*

</div>

---

## 📐 Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                     McAuley-Lab Amazon Reviews 2023                       │
│                     All_Beauty · 1.2M+ records · Parquet                  │
└───────────────────────────────┬──────────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │   Schema Enforcement   │ ← Quarantine poison records
                    │   AmazonReviewsLoader  │   to audit.quarantine_records
                    └───────────┬───────────┘
                                │  _source_file, _ingestion_timestamp, _batch_id
                    ┌───────────▼───────────┐
                    │       BRONZE           │ Immutable · Append-only
                    │   Delta Lakehouse      │ Partitioned by ingest_date
                    │   Time Travel enabled  │ Version history retained 30d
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
              │  │  Salted Broadcast Join       │   │  Skew mitigation on `asin`
              │  │  with Product Metadata       │   │  50-bucket salting +
              │  └──────────────┬──────────────┘   │  zero-shuffle broadcast
              │                 │                   │
              │  ┌─────────────▼──────────────┐   │
              │  │  Feature Engineering         │   │  sentiment_score, review_date,
              │  │  + Lineage Injection         │   │  review_length, is_verified_int
              │  └─────────────────────────────┘   │
              └─────────────────┬─────────────────┘
                                │  Idempotent MERGE INTO
                    ┌───────────▼───────────┐      (asin + user_id + timestamp)
                    │       SILVER           │ Cleaned · Enriched · Lineage-tagged
                    │   Delta Lakehouse      │ No duplicates · Exactly-once writes
                    └───────┬───────┬───────┘
                            │       │
              ┌─────────────▼─┐  ┌─▼─────────────────┐
              │  Data Quality  │  │   GoldTransformer   │
              │  Gate (ERROR   │  │  Window Functions   │
              │  halts pipeline│  │  90d rolling avg    │
              └───────────────┘  │  30d review velocity │
                                 └──┬──────────┬────────┘
                          ┌─────────▼──┐  ┌────▼──────────────┐
                          │GOLD: Daily │  │GOLD: Product      │
                          │Sentiment   │  │Health Scores      │
                          │by Category │  │(composite score)  │
                          └─────────────┘  └───────────────────┘
                                │                    │
                          ┌─────▼────────────────────▼──────┐
                          │   Power BI · Downstream ML       │
                          │   Analytical Platforms           │
                          └──────────────────────────────────┘

  Audit trail → audit.job_run_log     (every step, every run)
  Lineage graph → audit.data_lineage  (full hop-by-hop traceability)
  Quarantine → audit.quarantine_records
```

---

## 🏗️ Project Structure

```
voice_of_customer_pipeline/
│
├── config/
│   └── pipeline_config.yaml          # ← ALL pipeline behaviour driven from here
│                                     #   No hardcoded paths, schemas, or thresholds
│
├── notebooks/
│   └── 01_voc_pipeline_main.ipynb    # ← Main orchestration layer (Databricks/Jupyter)
│                                     #   Clean cells, no business logic
│
├── src/                              # ← Modular library (unit-testable, version-controlled)
│   ├── base.py                       #   Abstract interfaces (BaseLoader, BaseTransformer)
│   ├── ingestion/
│   │   ├── loader.py                 #   AmazonReviewsLoader + ProductMetadataLoader
│   │   └── bronze_writer.py          #   Append-only Bronze Delta writer
│   ├── processing/
│   │   ├── silver_transformer.py     #   Salting · Broadcast Join · MERGE INTO
│   │   └── gold_transformer.py       #   Window aggregations · Business metrics
│   ├── quality/
│   │   └── validator.py              #   Automated data quality contracts
│   ├── lineage/
│   │   └── tracker.py                #   Data lineage graph recorder
│   └── utils/
│       ├── config_loader.py          #   YAML config loader + validation
│       ├── spark_session.py          #   Config-driven SparkSession factory
│       └── logger.py                 #   Dual-output audit logger (console + Delta)
│
├── tests/
│   ├── test_processing/
│   │   └── test_silver_transformer.py
│   └── test_quality/
│       └── test_validator.py
│
├── docs/
│   └── data_acquisition.md           # Dataset download instructions
│
├── .github/workflows/ci.yml          # GitHub Actions: lint → test → validate
└── requirements.txt
```

---

## 🔑 Senior-Level Patterns Implemented

| Pattern | Implementation | File |
|---|---|---|
| **Metadata-Driven Ingestion** | All behaviour from YAML config — zero hardcoding | `config/pipeline_config.yaml` |
| **Schema Enforcement + Quarantine** | Invalid rows routed to `audit.quarantine_records` instead of crashing | `src/ingestion/loader.py` |
| **Salting for Skew Mitigation** | 50-bucket salt on `asin` distributes skewed join load evenly | `src/processing/silver_transformer.py` |
| **Broadcast Join** | Product metadata (<10MB) broadcast to eliminate shuffle entirely | `src/processing/silver_transformer.py` |
| **Idempotent MERGE INTO** | Run pipeline twice → same result (no duplicates) | `src/processing/silver_transformer.py` |
| **Interface-Based Design** | `BaseLoader` + `BaseTransformer` ABCs — swap storage without changing notebook | `src/base.py` |
| **Automatic Lineage Injection** | All 6 lineage columns attached by `BaseTransformer` at every hop | `src/base.py` |
| **Data Quality Contracts** | Pipeline halts on ERROR-severity failures before writing to Gold | `src/quality/validator.py` |
| **Structured Audit Logging** | Every step written to `audit.job_run_log` Delta table | `src/utils/logger.py` |
| **Data Lineage Graph** | Full hop-by-hop lineage in `audit.data_lineage` (Azure Purview compatible) | `src/lineage/tracker.py` |
| **Delta Time Travel** | Query Bronze table at any historical version to debug data issues | `notebooks/01_voc_pipeline_main.ipynb` |
| **Window Function Aggregations** | 90d rolling sentiment + 30d review velocity without costly groupBy | `src/processing/gold_transformer.py` |
| **Partition Tuning** | `shuffle_partitions=400` calculated for ~128MB per partition at 1M+ records | `config/pipeline_config.yaml` |
| **Adaptive Query Execution** | AQE enabled for dynamic optimisation of skewed joins | `src/utils/spark_session.py` |
| **Hybrid Notebook-Library** | Notebook as clean orchestrator; all logic in unit-testable `src/` | Architecture-wide |
| **CI/CD Pipeline** | Lint → Unit Tests → Config Validation on every PR | `.github/workflows/ci.yml` |

---

## 🚀 Quick Start

### 1. Install Dependencies
```bash
git clone https://github.com/<your-username>/voice-of-customer-pipeline.git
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

## 📊 Gold Layer Output Examples

### `gold/daily_sentiment_by_category`
| review_date | product_category | total_reviews | avg_sentiment | positive_review_pct |
|---|---|---|---|---|
| 2024-01-15 | Beauty | 3,412 | 0.7823 | 0.8241 |
| 2024-01-15 | Hair Care | 1,205 | 0.6941 | 0.7102 |

### `gold/product_health_scores`
| asin | product_title | total_reviews | rolling_90d_sentiment | composite_health_score |
|---|---|---|---|---|
| B001XYZ | CeraVe Moisturiser | 45,231 | 0.8901 | 0.8734 |
| B002ABC | Neutrogena SPF | 12,087 | 0.7234 | 0.7156 |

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
spark.read.format("delta").option("versionAsOf", 0) \
    .load("data/lakehouse/bronze/amazon_reviews") \
    .show(5)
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
