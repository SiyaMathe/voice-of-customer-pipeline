# Data Acquisition Guide
## McAuley-Lab Amazon Reviews 2023

**Dataset**: Amazon Reviews 2023  
**Source**: https://amazon-reviews-2023.github.io/  
**Category used**: All_Beauty (~1.2M records)  
**Format**: Parquet (HuggingFace Hub)

---

### Option 1 — HuggingFace Datasets (Recommended)

```python
from datasets import load_dataset
import os

os.makedirs("data/raw/amazon_reviews", exist_ok=True)
os.makedirs("data/raw/product_metadata", exist_ok=True)

# Reviews (~1.2M records for All_Beauty)
dataset = load_dataset(
    "McAuley-Lab/Amazon-Reviews-2023",
    "raw_review_All_Beauty",
    split="full",
    trust_remote_code=True,
)
dataset.to_parquet("data/raw/amazon_reviews/All_Beauty.parquet")

# Product Metadata (small — used for broadcast join)
metadata = load_dataset(
    "McAuley-Lab/Amazon-Reviews-2023",
    "raw_meta_All_Beauty",
    split="full",
    trust_remote_code=True,
)
metadata.to_parquet("data/raw/product_metadata/All_Beauty_meta.parquet")

print("✅ Data downloaded successfully.")
```

Run this once from the project root before running the notebook.

---

### Option 2 — Direct Download

```bash
# Reviews
wget "https://datarepo.eng.ucsd.edu/mcauley_group/data/amazon_2023/raw/review_categories/All_Beauty.jsonl.gz" \
     -O data/raw/amazon_reviews/All_Beauty.jsonl.gz

# Convert JSONL → Parquet using the helper script:
python scripts/jsonl_to_parquet.py
```

---

### Available Categories (other options)
| Category              | Approx. Size |
|-----------------------|--------------|
| All_Beauty            | 1.2M records |
| Electronics           | 6.9M records |
| Home_and_Kitchen      | 4.3M records |
| Clothing_Shoes_Jewelry| 12.1M records|
| Books                 | 29.5M records|

To switch categories, update `config/pipeline_config.yaml`:
```yaml
sources:
  amazon_reviews:
    category: "Electronics"   # Change this
```

---

### Expected Directory Structure After Download

```
data/
├── raw/
│   ├── amazon_reviews/
│   │   └── All_Beauty.parquet
│   └── product_metadata/
│       └── All_Beauty_meta.parquet
└── lakehouse/         ← Created by pipeline on first run
    ├── bronze/
    ├── silver/
    └── gold/
```
