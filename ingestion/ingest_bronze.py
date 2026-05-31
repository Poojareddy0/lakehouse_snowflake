"""
Bronze ingestion — retail sales dataset.
Downloads public UCI Online Retail dataset, validates, partitions by date,
and lands to Bronze S3 as Parquet.

Source: UCI ML Repository — Online Retail II dataset
        (500K+ real retail transactions, UK-based retailer, 2009-2011)

Usage:
    python ingest_bronze.py --date 2024-01-15
    python ingest_bronze.py --backfill --start 2024-01-01 --end 2024-01-31
"""
from __future__ import annotations

import argparse
import io
import logging
import os
from datetime import datetime, date, timedelta

import boto3
import pandas as pd
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

BRONZE_BUCKET = os.environ["BRONZE_BUCKET"]
AWS_REGION    = os.environ.get("AWS_REGION", "us-east-1")

# UCI Online Retail II dataset (public)
DATASET_URL = "https://archive.ics.uci.edu/ml/machine-learning-databases/00502/online_retail_II.xlsx"

REQUIRED_COLUMNS = {
    "Invoice", "StockCode", "Description", "Quantity",
    "InvoiceDate", "Price", "Customer ID", "Country"
}

COLUMN_RENAME = {
    "Invoice":     "invoice_id",
    "StockCode":   "stock_code",
    "Description": "description",
    "Quantity":    "quantity",
    "InvoiceDate": "invoice_date",
    "Price":       "unit_price",
    "Customer ID": "customer_id",
    "Country":     "country",
}


def download_dataset() -> pd.DataFrame:
    """Download UCI retail dataset and return as DataFrame."""
    logger.info("Downloading UCI Online Retail II dataset...")
    resp = requests.get(DATASET_URL, timeout=120)
    resp.raise_for_status()
    df = pd.read_excel(io.BytesIO(resp.content), sheet_name="Year 2010-2011")
    logger.info("Downloaded %d rows", len(df))
    return df


def validate_schema(df: pd.DataFrame) -> pd.DataFrame:
    """Validate required columns exist and basic constraints."""
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    df = df.rename(columns=COLUMN_RENAME)

    # Type enforcement
    df["invoice_date"] = pd.to_datetime(df["invoice_date"], errors="coerce")
    df["quantity"]     = pd.to_numeric(df["quantity"],     errors="coerce")
    df["unit_price"]   = pd.to_numeric(df["unit_price"],   errors="coerce")
    df["customer_id"]  = df["customer_id"].astype("Int64")  # nullable int

    # Add ingestion metadata
    df["_ingested_at"]   = datetime.utcnow().isoformat()
    df["_source"]        = "uci_online_retail_ii"
    df["_pipeline_version"] = "1.0"

    # Partition columns
    df["year"]  = df["invoice_date"].dt.year
    df["month"] = df["invoice_date"].dt.month
    df["day"]   = df["invoice_date"].dt.day

    logger.info("Schema validated. Rows after parse: %d", df.notna().all(axis=1).sum())
    return df


def land_to_bronze(df: pd.DataFrame, partition_date: date) -> dict:
    """
    Write a day's partition to Bronze S3 as Parquet.
    Partitioned by year/month/day for efficient downstream reads.
    Returns stats dict.
    """
    s3 = boto3.client("s3", region_name=AWS_REGION)

    day_df = df[
        (df["year"]  == partition_date.year) &
        (df["month"] == partition_date.month) &
        (df["day"]   == partition_date.day)
    ].copy()

    if day_df.empty:
        logger.warning("No data for %s — skipping", partition_date)
        return {"date": str(partition_date), "rows": 0, "skipped": True}

    # Write to parquet buffer
    buffer = io.BytesIO()
    day_df.to_parquet(buffer, index=False, engine="pyarrow", compression="snappy")
    buffer.seek(0)

    s3_key = (
        f"retail/year={partition_date.year}/"
        f"month={partition_date.month:02d}/"
        f"day={partition_date.day:02d}/"
        f"data.parquet"
    )

    s3.put_object(
        Bucket=BRONZE_BUCKET,
        Key=s3_key,
        Body=buffer.getvalue(),
        ContentType="application/octet-stream",
        Metadata={
            "rows":        str(len(day_df)),
            "ingested_at": datetime.utcnow().isoformat(),
        }
    )

    stats = {
        "date":          str(partition_date),
        "rows":          len(day_df),
        "s3_key":        s3_key,
        "size_kb":       round(buffer.tell() / 1024, 1),
        "null_customers": int(day_df["customer_id"].isna().sum()),
        "returns":        int((day_df["quantity"] < 0).sum()),
    }
    logger.info("Landed Bronze: %s | rows=%d | size=%.1fKB", s3_key, stats["rows"], stats["size_kb"])
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Land retail data to Bronze S3")
    parser.add_argument("--date",     type=date.fromisoformat, default=date.today())
    parser.add_argument("--backfill", action="store_true")
    parser.add_argument("--start",    type=date.fromisoformat)
    parser.add_argument("--end",      type=date.fromisoformat)
    args = parser.parse_args()

    df = download_dataset()
    df = validate_schema(df)

    if args.backfill:
        if not args.start or not args.end:
            parser.error("--backfill requires --start and --end")
        current = args.start
        total_rows = 0
        while current <= args.end:
            stats = land_to_bronze(df, current)
            total_rows += stats["rows"]
            current += timedelta(days=1)
        logger.info("Backfill complete. Total rows landed: %d", total_rows)
    else:
        land_to_bronze(df, args.date)


if __name__ == "__main__":
    main()
