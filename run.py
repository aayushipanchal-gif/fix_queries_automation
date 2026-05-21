#!/usr/bin/env python3
"""
Athena ML Pipeline Runner
=========================
Usage:
    python run.py --dry-run        # Print all rendered SQL steps, execute nothing
    python run.py --run            # Execute all steps against Athena
    python run.py --run --start 5  # Resume from step 5 onwards
"""

import argparse
import logging
import os
import re
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import boto3
import yaml

# ── Paths ─────────────────────────────────────────────────────────────────────
BASE_DIR    = Path(__file__).parent
CONFIG_PATH = BASE_DIR / "config.yaml"
TEMPLATE_PATH = BASE_DIR / "pipeline.sql.template"
LOG_DIR     = BASE_DIR / "logs"
LOG_DIR.mkdir(exist_ok=True)

# ── Logging ───────────────────────────────────────────────────────────────────
log_file = LOG_DIR / f"run_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
# Force UTF-8 on Windows (avoids cp1252 UnicodeEncodeError)
if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_file, encoding="utf-8"),
    ],
)
log = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════════════════
# CONFIG LOADING
# ══════════════════════════════════════════════════════════════════════════════

def load_config() -> dict:
    with open(CONFIG_PATH) as f:
        cfg = yaml.safe_load(f)
    log.info(f"Config loaded from {CONFIG_PATH}")
    return cfg


def build_template_vars(cfg: dict) -> dict:
    """Build all substitution variables from config."""
    # Derive year/month from training start date (source of truth)
    train_start = cfg["train"]["organic_start"]   # e.g. "20260421"
    year  = int(train_start[:4])
    month = int(train_start[4:6])

    # Days lists -> comma-separated SQL strings
    def days_str(days): return ", ".join(str(d) for d in days)

    # Organic partition date range -> list of YYYYMMDD strings
    part_cfg   = cfg["organic_partitions"]
    part_start = datetime.strptime(str(part_cfg["start"]), "%Y%m%d")
    part_end   = datetime.strptime(str(part_cfg["end"]),   "%Y%m%d")
    partitions = []
    cur = part_start
    while cur <= part_end:
        partitions.append(cur.strftime("%Y%m%d"))
        cur += timedelta(days=1)
    s3_org = cfg["s3_organic_base"]
    partition_lines = "\n".join(
        f"PARTITION (event_date='{d}') LOCATION '{s3_org}/{d}/'"
        for d in partitions
    )
    organic_partition_sql = (
        f"ALTER TABLE {cfg['database']}.organic ADD IF NOT EXISTS\n"
        + partition_lines
        + ";"
    )

    return {
        "database":               cfg["database"],
        "bundle_id":              cfg["bundle_id"],
        "master_profile_table":   cfg.get("master_profile_table", "master_profiles_grofers.global_device_profiles"),
        "s3_base":                cfg["s3_base"],
        "s3_organic_base":        cfg["s3_organic_base"],
        "year":                   year,
        "month":                  month,
        "city_pincode_days":      days_str(cfg["city_pincode_days"]),
        "organic_filter_bids_days": days_str(cfg["organic_filter_bids_days"]),
        "train_organic_start":    cfg["train"]["organic_start"],
        "train_organic_end":      cfg["train"]["organic_end"],
        "train_bids_days":        days_str(cfg["train"]["bids_days"]),
        "train_recency_anchor":   cfg["train"]["recency_anchor"],
        "val_organic_start":      cfg["val"]["organic_start"],
        "val_organic_end":        cfg["val"]["organic_end"],
        "val_bids_days":          days_str(cfg["val"]["bids_days"]),
        "val_recency_anchor":     cfg["val"]["recency_anchor"],
        "organic_partition_sql":  organic_partition_sql,
    }


# ══════════════════════════════════════════════════════════════════════════════
# SQL PARSING  — split template into numbered steps
# ══════════════════════════════════════════════════════════════════════════════

# Step header pattern:  -- [N] STEP NAME  or  -- [N.5] STEP NAME
STEP_HEADER = re.compile(r"--\s*={10,}\s*\n--\s*\[(\d+(?:\.\d+)?)\]\s*(.*?)\s*\n--\s*={10,}")


def parse_steps(sql: str) -> list[dict]:
    """
    Split rendered SQL into a list of step dicts:
        { "num": "5", "name": "CLEAN ORGANIC TRAINING", "sql_blocks": [...] }
    Each step may contain multiple individual SQL statements (DDL + SELECT checks).
    """
    matches = list(STEP_HEADER.finditer(sql))
    steps = []
    for i, m in enumerate(matches):
        start = m.end()
        end   = matches[i + 1].start() if i + 1 < len(matches) else len(sql)
        body  = sql[start:end].strip()

        # Split body on statement boundaries (semicolons followed by blank line or EOF)
        raw_stmts = re.split(r";\s*\n", body)
        stmts = [s.strip() for s in raw_stmts if s.strip()]

        steps.append({
            "num":        m.group(1),
            "name":       m.group(2).strip(),
            "sql_blocks": stmts,
        })
    return steps


# ══════════════════════════════════════════════════════════════════════════════
# ATHENA EXECUTION
# ══════════════════════════════════════════════════════════════════════════════

def make_athena_client(cfg: dict):
    aws = cfg["aws"]
    return boto3.client(
        "athena",
        region_name          = aws["region"],
        aws_access_key_id    = aws["access_key_id"],
        aws_secret_access_key= aws["secret_access_key"],
    )


def run_query(client, sql: str, cfg: dict, label: str) -> str:
    """Submit one SQL statement to Athena and poll until complete. Returns query_id."""
    resp = client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": cfg["database"]},
        ResultConfiguration={"OutputLocation": cfg["aws"]["athena_output"]},
    )
    qid = resp["QueryExecutionId"]
    log.info(f"    Submitted [{label}] -> query_id={qid}")

    poll  = cfg.get("poll_interval_seconds", 10)
    limit = cfg.get("query_timeout_seconds", 7200)
    elapsed = 0

    while elapsed < limit:
        time.sleep(poll)
        elapsed += poll
        status = client.get_query_execution(QueryExecutionId=qid)
        state  = status["QueryExecution"]["Status"]["State"]

        if state == "SUCCEEDED":
            stats  = status["QueryExecution"].get("Statistics", {})
            scanned = stats.get("DataScannedInBytes", 0)
            log.info(f"    OK SUCCEEDED in {elapsed}s | scanned {scanned/1e9:.2f} GB")
            return qid

        elif state in ("FAILED", "CANCELLED"):
            reason = status["QueryExecution"]["Status"].get("StateChangeReason", "unknown")
            log.error(f"    FAILED {state}: {reason}")
            raise RuntimeError(f"Query {qid} {state}: {reason}")

        else:
            log.info(f"    ... {state} ({elapsed}s elapsed)")

    raise TimeoutError(f"Query {qid} exceeded timeout of {limit}s")


# ══════════════════════════════════════════════════════════════════════════════
# MAIN PIPELINE
# ══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="Athena ML Pipeline Runner")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true",
                      help="Print all rendered SQL steps. Execute nothing.")
    mode.add_argument("--run",     action="store_true",
                      help="Execute all steps against Athena.")
    parser.add_argument("--start", type=float, default=0,
                        help="Skip steps with step number < this value (e.g. --start 5 resumes from step 5).")
    args = parser.parse_args()

    # ── Load config & render template ─────────────────────────────────────────
    cfg      = load_config()
    tvars    = build_template_vars(cfg)
    template = TEMPLATE_PATH.read_text()

    try:
        rendered = template.format(**tvars)
    except KeyError as e:
        log.error(f"Template variable missing: {e}")
        sys.exit(1)

    steps = parse_steps(rendered)
    log.info(f"Pipeline has {len(steps)} steps")

    # ── Dry run ───────────────────────────────────────────────────────────────
    if args.dry_run:
        separator = "=" * 80
        lines = []
        lines.append(f"\n{'#'*80}")
        lines.append(f"#  DRY RUN — {len(steps)} steps  |  bundle_id={cfg['bundle_id']}")
        lines.append(f"#  train: {cfg['train']['organic_start']} -> {cfg['train']['organic_end']}  "
                     f"|  val: {cfg['val']['organic_start']} -> {cfg['val']['organic_end']}")
        lines.append(f"{'#'*80}\n")

        for step in steps:
            num_float = float(step["num"])
            skipped   = num_float < args.start
            tag       = "  [SKIP]" if skipped else ""
            lines.append(f"\n{separator}")
            lines.append(f"-- STEP [{step['num']}]  {step['name']}{tag}")
            lines.append(separator)
            for i, sql in enumerate(step["sql_blocks"], 1):
                lines.append(f"\n-- Statement {i}/{len(step['sql_blocks'])}:")
                lines.append(sql + ";")
        lines.append(f"\n{'#'*80}")
        lines.append(f"#  END OF DRY RUN — to execute, run:  python run.py --run")
        lines.append(f"{'#'*80}\n")

        output = "\n".join(lines)

        # Print to terminal
        print(output)

        # Save rendered SQL to logs/
        dry_run_file = LOG_DIR / f"dry_run_{datetime.now().strftime('%Y%m%d_%H%M%S')}.sql"
        dry_run_file.write_text(output)
        log.info(f"Dry-run SQL saved to {dry_run_file}")
        return

    # ── Actual run ────────────────────────────────────────────────────────────
    client = make_athena_client(cfg)
    log.info(f"Starting pipeline | bundle_id={cfg['bundle_id']}")
    log.info(f"Train: {cfg['train']['organic_start']} -> {cfg['train']['organic_end']}")
    log.info(f"Val:   {cfg['val']['organic_start']}   -> {cfg['val']['organic_end']}")
    log.info(f"Athena output: {cfg['aws']['athena_output']}")

    pipeline_start = time.time()
    completed = []
    failed    = []

    for step in steps:
        num_float = float(step["num"])
        if num_float < args.start:
            log.info(f"[Step {step['num']}] SKIPPED (--start {args.start})")
            continue

        log.info(f"[Step {step['num']}] {step['name']} — {len(step['sql_blocks'])} statement(s)")
        step_start = time.time()

        try:
            for i, sql in enumerate(step["sql_blocks"], 1):
                label = f"Step {step['num']} stmt {i}/{len(step['sql_blocks'])}"
                # Skip pure SELECT statements used only as sanity checks in the original SQL
                if sql.strip().upper().startswith("SELECT"):
                    log.info(f"    -> Skipping SELECT check (stmt {i}) — dry-run only")
                    continue
                run_query(client, sql, cfg, label)

            elapsed = time.time() - step_start
            log.info(f"[Step {step['num']}] OK DONE in {elapsed:.1f}s")
            completed.append(step["num"])

        except Exception as e:
            elapsed = time.time() - step_start
            log.error(f"[Step {step['num']}] FAILED FAILED after {elapsed:.1f}s: {e}")
            failed.append(step["num"])
            log.error("Pipeline halted. Fix the error and re-run with "
                      f"--start {step['num']} to resume from this step.")
            break

    total = time.time() - pipeline_start
    log.info(f"\n{'='*60}")
    log.info(f"Pipeline finished in {total/60:.1f} min")
    log.info(f"  Completed steps : {completed}")
    if failed:
        log.error(f"  Failed steps    : {failed}")
        sys.exit(1)
    else:
        log.info(f"  All steps completed successfully OK")
    log.info(f"  Full log saved  : {log_file}")


if __name__ == "__main__":
    main()