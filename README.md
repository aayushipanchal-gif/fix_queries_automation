# Athena ML Pipeline — Automation

## Project Structure

```
athena_pipeline/
├── config.yaml               ← ALL your settings live here
├── pipeline.sql.template     ← Parameterized SQL (do not edit directly)
├── run.py                    ← Execution runner
├── requirements.txt
└── logs/
    └── run_YYYYMMDD_HHMMSS.log
```

---

## Setup

```bash
pip install -r requirements.txt
```

---

## Configuration (`config.yaml`)

Edit **only** `config.yaml` between runs. Key sections:

| Section | What to change |
|---|---|
| `aws` | Your access key, secret, region, Athena output S3 path |
| `bundle_id` | Target app (e.g. `com.grofers.customerapp`) |
| `organic_partitions` | List of `YYYYMMDD` dates available in S3 |
| `city_pincode_days` | Days used to build city→pincode map |
| `organic_filter_bids_days` | Days used to match devices in organic filter |
| `train.organic_start/end` | Date range for training organic data (`YYYYMMDD`) |
| `train.bids_days` | Days from `rtb_bids` for training negatives |
| `train.recency_anchor` | Anchor date for recency buckets (`YYYY-MM-DD`) |
| `val.*` | Same as `train.*` but for validation |
| `master_profile_table` | Full Athena table name for master profiles (e.g. `master_profiles_grofers.global_device_profiles`) |

> **Note:** `year` and `month` are auto-derived from `train.organic_start`.

---

## Usage

### 1. Dry Run — preview all SQL without executing anything
```bash
python run.py --dry-run
```
Prints every rendered SQL statement, step by step. Use this to verify
dates, paths, and bundle_id are correct before touching Athena.

### 2. Actual Run — execute all 14 steps
```bash
python run.py --run
```

### 3. Resume from a specific step (e.g. after a failure at step 8)
```bash
python run.py --run --start 8
```

### 4. Dry-run from step 5 onwards (preview only)
```bash
python run.py --dry-run --start 5
```

---

## How Steps Map to the Original SQL

| Step | Table Created | Notes |
|---|---|---|
| 1 | `ml_simple_shabbir_grofers` DB | CREATE DATABASE |
| 2 | `organic` | External table + partitions from config |
| 2.5 | `city_pincode_map` | City→pincode bridge |
| 3 | `organic_filtered` | Filtered by bundle_id + install events |
| 4 | `top_makers_models`, `top_carriers` | Lookup tables |
| 5 | `organic_clean_train` | Cleaned train positives |
| 6 | `organic_clean_val` | Cleaned val positives |
| 7 | `train/val/test_pos_devices` | Positive device ID lists |
| 8 | `bids_clean_train` | Training bid negatives pool |
| 9 | `bids_clean_val` | Validation bid negatives pool |
| 10 | `train/val_positives` | Label=1 tables |
| 11 | `train/val_negatives` | Label=0 tables (3:1 ratio) |
| 12 | `training_data`, `validation_data` | Combined base datasets |
| 13 | `training_data_final_v2` | Final training set with all features |
| 14 | `validation_data_final_v2` | Final validation set with all features |

---

## Notes

- **SELECT sanity checks** from the original SQL (e.g. `SELECT COUNT(*) FROM ...`) are skipped in `--run` mode since they're informational only. They are shown in `--dry-run`.
- If a step fails, the pipeline halts and tells you exactly which step to resume from.
- All runs are logged to `logs/run_YYYYMMDD_HHMMSS.log`.
- AWS credentials stay local in `config.yaml` — never committed to git (add to `.gitignore`).
