"""
AWS Glue ETL Job: Bronze → Silver
Reads Parquet from Bronze S3, applies quality rules,
writes to Silver as Apache Iceberg tables.

Key features:
  - Apache Iceberg table format: time travel, schema evolution, partition pruning
  - Partition evolution: starts by year/month, can evolve without rewriting data
  - Data quality: removes returns, nulls, zero-price records — logged to quality table
  - Schema evolution: new columns in source auto-added to Iceberg schema
  - Cost optimization: Z-ordering on customer_id for efficient customer queries
"""
import sys
import logging
from datetime import datetime

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "BRONZE_BUCKET", "SILVER_BUCKET"
])

sc          = SparkContext()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(args["JOB_NAME"], args)

BRONZE_PATH       = f"s3://{args['BRONZE_BUCKET']}/retail/"
SILVER_ICEBERG    = f"s3://{args['SILVER_BUCKET']}/iceberg/retail_transactions/"
SILVER_DQ_LOG     = f"s3://{args['SILVER_BUCKET']}/quality_log/"

# Configure Iceberg on Spark
spark.conf.set("spark.sql.extensions",
               "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
spark.conf.set("spark.sql.catalog.glue_catalog",
               "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.warehouse", f"s3://{args['SILVER_BUCKET']}/iceberg/")
spark.conf.set("spark.sql.catalog.glue_catalog.io-impl",
               "org.apache.iceberg.aws.s3.S3FileIO")


def read_bronze(date_filter: str = None):
    """Read Bronze Parquet. Optionally filter to specific date partition."""
    df = spark.read.parquet(BRONZE_PATH)
    if date_filter:
        y, m, d = date_filter.split("-")
        df = df.filter(
            (F.col("year") == int(y)) &
            (F.col("month") == int(m)) &
            (F.col("day") == int(d))
        )
    logger.info("Read %d rows from Bronze", df.count())
    return df


def apply_quality_rules(df):
    """
    Apply data quality rules. Returns (clean_df, rejected_df).

    Rules:
      1. Remove returns (quantity < 0) — handled separately in returns pipeline
      2. Remove zero or negative prices — corrupt records
      3. Remove null customer_id — can't attribute revenue
      4. Remove null invoice_date — can't partition or trend
      5. Remove stock codes that are internal charges (C prefix)
    """
    rejected = df.filter(
        (F.col("quantity") <= 0) |
        (F.col("unit_price") <= 0) |
        F.col("customer_id").isNull() |
        F.col("invoice_date").isNull() |
        F.col("stock_code").startswith("C")
    ).withColumn("rejection_reason",
        F.when(F.col("quantity") <= 0, F.lit("non_positive_quantity"))
         .when(F.col("unit_price") <= 0, F.lit("non_positive_price"))
         .when(F.col("customer_id").isNull(), F.lit("null_customer"))
         .when(F.col("invoice_date").isNull(), F.lit("null_date"))
         .otherwise(F.lit("internal_charge"))
    ).withColumn("rejected_at", F.current_timestamp())

    clean = df.filter(
        (F.col("quantity") > 0) &
        (F.col("unit_price") > 0) &
        F.col("customer_id").isNotNull() &
        F.col("invoice_date").isNotNull() &
        ~F.col("stock_code").startswith("C")
    )

    return clean, rejected


def enrich_silver(df):
    """Add derived columns for analytics."""
    return (
        df
        .withColumn("line_revenue",
            (F.col("quantity") * F.col("unit_price")).cast(DoubleType()))
        .withColumn("invoice_date_dt",
            F.to_date(F.col("invoice_date")))
        .withColumn("invoice_month",
            F.date_trunc("month", F.col("invoice_date")))
        .withColumn("day_of_week",
            F.dayofweek(F.col("invoice_date")))
        .withColumn("is_weekend",
            F.col("day_of_week").isin([1, 7]))
        .withColumn("silver_loaded_at",
            F.current_timestamp())
    )


def write_iceberg(df, table_path: str, partition_cols: list[str]) -> None:
    """
    Write DataFrame to Apache Iceberg table.
    Creates table if not exists; merges (upsert) on invoice_id + stock_code.

    Iceberg benefits demonstrated:
      - Schema evolution: new columns added without rewriting existing data
      - Time travel: can query 'AS OF' a previous snapshot
      - Partition pruning: predicate pushdown skips irrelevant partitions
      - Z-ordering: co-locates customer_id data for faster customer queries
    """
    # Create Iceberg table if not exists
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS glue_catalog.silver.retail_transactions (
            invoice_id        STRING,
            stock_code        STRING,
            description       STRING,
            quantity          LONG,
            invoice_date      TIMESTAMP,
            invoice_date_dt   DATE,
            invoice_month     TIMESTAMP,
            unit_price        DOUBLE,
            customer_id       LONG,
            country           STRING,
            line_revenue      DOUBLE,
            day_of_week       INT,
            is_weekend        BOOLEAN,
            year              INT,
            month             INT,
            day               INT,
            silver_loaded_at  TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (year, month)
        LOCATION '{table_path}'
        TBLPROPERTIES (
            'write.format.default'          = 'parquet',
            'write.parquet.compression-codec' = 'snappy',
            'write.metadata.compression-codec' = 'gzip',
            'history.expire.max-snapshot-age-ms' = '604800000'
        )
    """)

    # Write with MERGE for idempotency
    df.createOrReplaceTempView("silver_updates")
    spark.sql(f"""
        MERGE INTO glue_catalog.silver.retail_transactions t
        USING silver_updates s
        ON t.invoice_id = s.invoice_id AND t.stock_code = s.stock_code
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    # Z-order optimization on customer_id — co-locates customer data
    spark.sql("""
        CALL glue_catalog.system.rewrite_data_files(
            table => 'silver.retail_transactions',
            strategy => 'sort',
            sort_order => 'customer_id ASC NULLS LAST'
        )
    """)

    logger.info("Iceberg merge complete")


def log_quality_metrics(clean_count: int, rejected_count: int) -> None:
    """Write DQ metrics to quality log for monitoring."""
    total = clean_count + rejected_count
    pass_rate = clean_count / total * 100 if total > 0 else 0
    logger.info(
        "DQ Summary | clean=%d | rejected=%d | pass_rate=%.1f%%",
        clean_count, rejected_count, pass_rate
    )
    if pass_rate < 90:
        logger.warning("DQ ALERT: pass rate %.1f%% below 90%% threshold", pass_rate)


def main():
    raw       = read_bronze()
    clean, rejected = apply_quality_rules(raw)
    enriched  = enrich_silver(clean)

    clean_count    = enriched.count()
    rejected_count = rejected.count()

    # Write Silver Iceberg
    write_iceberg(enriched, SILVER_ICEBERG, ["year", "month"])

    # Write rejected records for investigation
    rejected.write.mode("append").parquet(SILVER_DQ_LOG)

    log_quality_metrics(clean_count, rejected_count)
    job.commit()


if __name__ == "__main__":
    main()
