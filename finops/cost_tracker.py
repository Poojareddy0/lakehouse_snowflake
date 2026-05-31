"""
FinOps cost tracker.
Pulls AWS Cost Explorer data daily and loads pipeline cost-per-run
into Snowflake FINOPS schema for monitoring and optimization.

Tracks costs for:
  - S3 storage per layer (Bronze / Silver / Gold)
  - Glue job DPU hours (most expensive component)
  - Snowflake credit consumption per warehouse

Usage:
    python cost_tracker.py --date 2024-01-15
"""
from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import date, timedelta

import boto3
import snowflake.connector

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

AWS_REGION         = os.environ.get("AWS_REGION", "us-east-1")
SNOWFLAKE_ACCOUNT  = os.environ["SNOWFLAKE_ACCOUNT"]
SNOWFLAKE_USER     = os.environ["SNOWFLAKE_USER"]
SNOWFLAKE_PASSWORD = os.environ["SNOWFLAKE_PASSWORD"]
SNOWFLAKE_DATABASE = os.environ["SNOWFLAKE_DATABASE"]

# Tag used to filter costs to this project only
COST_TAG_KEY   = "project"
COST_TAG_VALUE = "lakehouse-pipeline"


def get_aws_costs(start: date, end: date) -> list[dict]:
    """
    Pull daily AWS costs from Cost Explorer, filtered to this project's tag.
    Breaks down by service (S3, Glue, etc.)
    """
    ce = boto3.client("ce", region_name="us-east-1")  # Cost Explorer is global

    response = ce.get_cost_and_usage(
        TimePeriod={
            "Start": start.isoformat(),
            "End":   end.isoformat(),
        },
        Granularity="DAILY",
        Filter={
            "Tags": {
                "Key":    COST_TAG_KEY,
                "Values": [COST_TAG_VALUE],
            }
        },
        GroupBy=[
            {"Type": "DIMENSION", "Key": "SERVICE"},
        ],
        Metrics=["UnblendedCost", "UsageQuantity"],
    )

    rows = []
    for result in response["ResultsByTime"]:
        period_start = result["TimePeriod"]["Start"]
        for group in result["Groups"]:
            service = group["Keys"][0]
            cost    = float(group["Metrics"]["UnblendedCost"]["Amount"])
            unit    = group["Metrics"]["UnblendedCost"]["Unit"]
            rows.append({
                "cost_date":       period_start,
                "aws_service":     service,
                "cost_usd":        cost,
                "currency":        unit,
                "tag_project":     COST_TAG_VALUE,
            })

    logger.info("Pulled %d AWS cost rows for %s to %s", len(rows), start, end)
    return rows


def get_snowflake_costs(conn, target_date: date) -> list[dict]:
    """
    Pull Snowflake credit consumption from ACCOUNT_USAGE views.
    Breaks down by warehouse.
    """
    query = """
        SELECT
            DATE(start_time)            AS cost_date,
            warehouse_name,
            SUM(credits_used)           AS credits_used,
            SUM(credits_used * 2.0)     AS estimated_cost_usd,  -- ~$2/credit for standard
            COUNT(*)                    AS query_count
        FROM snowflake.account_usage.warehouse_metering_history
        WHERE DATE(start_time) = %(target_date)s
          AND warehouse_name ILIKE 'LAKEHOUSE%%'
        GROUP BY 1, 2
        ORDER BY 1, 2
    """
    cursor = conn.cursor()
    cursor.execute(query, {"target_date": target_date.isoformat()})
    rows = []
    for row in cursor.fetchall():
        rows.append({
            "cost_date":           str(row[0]),
            "warehouse_name":      row[1],
            "credits_used":        float(row[2]),
            "estimated_cost_usd":  float(row[3]),
            "query_count":         int(row[4]),
        })
    logger.info("Pulled %d Snowflake cost rows", len(rows))
    return rows


def load_costs_to_snowflake(conn, aws_costs: list[dict], sf_costs: list[dict], run_date: date) -> None:
    """Upsert cost records into FINOPS schema."""
    cursor = conn.cursor()

    # Create tables if not exist
    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_DATABASE}.FINOPS.AWS_DAILY_COSTS (
            cost_date        DATE,
            aws_service      VARCHAR,
            cost_usd         FLOAT,
            currency         VARCHAR,
            tag_project      VARCHAR,
            loaded_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
    """)

    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {SNOWFLAKE_DATABASE}.FINOPS.SNOWFLAKE_DAILY_COSTS (
            cost_date             DATE,
            warehouse_name        VARCHAR,
            credits_used          FLOAT,
            estimated_cost_usd    FLOAT,
            query_count           INTEGER,
            loaded_at             TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
        )
    """)

    # Insert AWS costs
    if aws_costs:
        cursor.executemany(
            f"""
            INSERT INTO {SNOWFLAKE_DATABASE}.FINOPS.AWS_DAILY_COSTS
            (cost_date, aws_service, cost_usd, currency, tag_project)
            VALUES (%(cost_date)s, %(aws_service)s, %(cost_usd)s, %(currency)s, %(tag_project)s)
            """,
            aws_costs,
        )
        logger.info("Inserted %d AWS cost rows", len(aws_costs))

    # Insert Snowflake costs
    if sf_costs:
        cursor.executemany(
            f"""
            INSERT INTO {SNOWFLAKE_DATABASE}.FINOPS.SNOWFLAKE_DAILY_COSTS
            (cost_date, warehouse_name, credits_used, estimated_cost_usd, query_count)
            VALUES (%(cost_date)s, %(warehouse_name)s, %(credits_used)s,
                    %(estimated_cost_usd)s, %(query_count)s)
            """,
            sf_costs,
        )
        logger.info("Inserted %d Snowflake cost rows", len(sf_costs))

    conn.commit()


def print_cost_summary(aws_costs: list[dict], sf_costs: list[dict]) -> None:
    """Print a cost summary to logs."""
    total_aws = sum(r["cost_usd"] for r in aws_costs)
    total_sf  = sum(r["estimated_cost_usd"] for r in sf_costs)
    total     = total_aws + total_sf

    logger.info("=" * 50)
    logger.info("DAILY COST SUMMARY")
    logger.info("  AWS total:       $%.4f", total_aws)
    for r in aws_costs:
        if r["cost_usd"] > 0.001:
            logger.info("    %-30s $%.4f", r["aws_service"], r["cost_usd"])
    logger.info("  Snowflake total: $%.4f (%.4f credits)", total_sf,
                sum(r["credits_used"] for r in sf_costs))
    logger.info("  PIPELINE TOTAL:  $%.4f", total)
    logger.info("=" * 50)

    # FinOps alert — flag if daily cost spikes
    if total > 10.0:
        logger.warning("FINOPS ALERT: Daily pipeline cost $%.2f exceeds $10 threshold", total)


def main() -> None:
    parser = argparse.ArgumentParser(description="Track pipeline costs")
    parser.add_argument("--date", type=date.fromisoformat, default=date.today() - timedelta(days=1))
    args = parser.parse_args()

    target_date = args.date
    next_date   = target_date + timedelta(days=1)

    conn = snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        database=SNOWFLAKE_DATABASE,
    )

    try:
        aws_costs = get_aws_costs(target_date, next_date)
        sf_costs  = get_snowflake_costs(conn, target_date)
        load_costs_to_snowflake(conn, aws_costs, sf_costs, target_date)
        print_cost_summary(aws_costs, sf_costs)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
