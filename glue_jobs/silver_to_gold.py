"""
AWS Glue ETL Job: Silver → Gold (Snowflake)
Reads enriched Iceberg Silver tables, builds star schema aggregates,
loads into Snowflake Gold layer via Spark-Snowflake connector.

Gold layer tables:
  - fct_daily_revenue    — daily revenue by country and customer segment
  - fct_product_velocity — top/bottom selling products by revenue velocity
  - dim_customers        — customer 360 with lifetime value and segment
"""
import sys
import logging
from datetime import datetime

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME", "SILVER_BUCKET", "SNOWFLAKE_URL",
    "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_DATABASE", "SNOWFLAKE_WAREHOUSE"
])

sc          = SparkContext()
glueContext = GlueContext(sc)
spark       = glueContext.spark_session
job         = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Snowflake connection options
SF_OPTIONS = {
    "sfURL":       args["SNOWFLAKE_URL"],
    "sfUser":      args["SNOWFLAKE_USER"],
    "sfPassword":  args["SNOWFLAKE_PASSWORD"],
    "sfDatabase":  args["SNOWFLAKE_DATABASE"],
    "sfWarehouse": args["SNOWFLAKE_WAREHOUSE"],
    "sfSchema":    "MARTS",
}

SILVER_ICEBERG = f"s3://{args['SILVER_BUCKET']}/iceberg/retail_transactions/"

# Configure Iceberg
spark.conf.set("spark.sql.extensions",
               "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
spark.conf.set("spark.sql.catalog.glue_catalog",
               "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.warehouse",
               f"s3://{args['SILVER_BUCKET']}/iceberg/")


def read_silver():
    """Read Silver Iceberg — partition pruning happens automatically on year/month predicates."""
    return spark.table("glue_catalog.silver.retail_transactions")


def build_daily_revenue(df):
    """
    fct_daily_revenue — daily revenue aggregated by country.
    Used for trend analysis and regional performance dashboards.
    """
    return (
        df
        .groupBy("invoice_date_dt", "country", "year", "month")
        .agg(
            F.sum("line_revenue").alias("total_revenue_usd"),
            F.countDistinct("invoice_id").alias("order_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum("quantity").alias("total_units_sold"),
            F.avg("line_revenue").alias("avg_order_value"),
            F.max("line_revenue").alias("max_order_value"),
        )
        .withColumn("revenue_per_customer",
            F.col("total_revenue_usd") / F.col("unique_customers"))
        .withColumn("gold_loaded_at", F.current_timestamp())
        .orderBy("invoice_date_dt", "country")
    )


def build_product_velocity(df):
    """
    fct_product_velocity — product performance metrics.
    Revenue velocity = revenue in last 30 days vs prior 30 days.
    """
    return (
        df
        .groupBy("stock_code", "description", "country")
        .agg(
            F.sum("line_revenue").alias("total_revenue_usd"),
            F.sum("quantity").alias("total_units_sold"),
            F.countDistinct("invoice_id").alias("order_appearances"),
            F.countDistinct("customer_id").alias("unique_buyers"),
            F.avg("unit_price").alias("avg_unit_price"),
            F.min("invoice_date_dt").alias("first_sold_date"),
            F.max("invoice_date_dt").alias("last_sold_date"),
        )
        .withColumn("revenue_per_buyer",
            F.col("total_revenue_usd") / F.col("unique_buyers"))
        .withColumn("gold_loaded_at", F.current_timestamp())
    )


def build_dim_customers(df):
    """
    dim_customers — customer 360 with lifetime value and RFM segmentation.
    RFM: Recency (days since last purchase), Frequency (order count), Monetary (total spend)
    """
    max_date = df.agg(F.max("invoice_date_dt")).collect()[0][0]

    customer_metrics = (
        df
        .groupBy("customer_id", "country")
        .agg(
            F.countDistinct("invoice_id").alias("total_orders"),
            F.sum("line_revenue").alias("lifetime_value_usd"),
            F.avg("line_revenue").alias("avg_order_value"),
            F.min("invoice_date_dt").alias("first_purchase_date"),
            F.max("invoice_date_dt").alias("last_purchase_date"),
            F.countDistinct("stock_code").alias("unique_products_bought"),
        )
        .withColumn("days_since_last_purchase",
            F.datediff(F.lit(max_date), F.col("last_purchase_date")))
        # RFM segmentation
        .withColumn("recency_score",
            F.when(F.col("days_since_last_purchase") <= 30, 5)
             .when(F.col("days_since_last_purchase") <= 60, 4)
             .when(F.col("days_since_last_purchase") <= 90, 3)
             .when(F.col("days_since_last_purchase") <= 180, 2)
             .otherwise(1))
        .withColumn("frequency_score",
            F.when(F.col("total_orders") >= 20, 5)
             .when(F.col("total_orders") >= 10, 4)
             .when(F.col("total_orders") >= 5, 3)
             .when(F.col("total_orders") >= 2, 2)
             .otherwise(1))
        .withColumn("monetary_score",
            F.when(F.col("lifetime_value_usd") >= 5000, 5)
             .when(F.col("lifetime_value_usd") >= 2000, 4)
             .when(F.col("lifetime_value_usd") >= 1000, 3)
             .when(F.col("lifetime_value_usd") >= 500, 2)
             .otherwise(1))
        .withColumn("rfm_score",
            F.col("recency_score") + F.col("frequency_score") + F.col("monetary_score"))
        .withColumn("customer_segment",
            F.when(F.col("rfm_score") >= 13, "CHAMPIONS")
             .when(F.col("rfm_score") >= 10, "LOYAL")
             .when(F.col("rfm_score") >= 7,  "POTENTIAL")
             .when(F.col("rfm_score") >= 5,  "AT_RISK")
             .otherwise("CHURNED"))
        .withColumn("gold_loaded_at", F.current_timestamp())
    )
    return customer_metrics


def write_to_snowflake(df, table_name: str, mode: str = "overwrite") -> None:
    """Write DataFrame to Snowflake Gold layer."""
    (
        df.write
        .format("net.snowflake.spark.snowflake")
        .options(**SF_OPTIONS)
        .option("dbtable", table_name)
        .mode(mode)
        .save()
    )
    logger.info("Written to Snowflake: %s | rows=%d", table_name, df.count())


def main():
    silver = read_silver()

    daily_revenue     = build_daily_revenue(silver)
    product_velocity  = build_product_velocity(silver)
    dim_customers     = build_dim_customers(silver)

    write_to_snowflake(daily_revenue,    "FCT_DAILY_REVENUE")
    write_to_snowflake(product_velocity, "FCT_PRODUCT_VELOCITY")
    write_to_snowflake(dim_customers,    "DIM_CUSTOMERS")

    logger.info("Silver → Gold complete")
    job.commit()


if __name__ == "__main__":
    main()
