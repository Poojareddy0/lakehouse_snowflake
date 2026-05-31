"""
Airflow DAG: lakehouse_pipeline
Full pipeline: Bronze ingest → Glue Bronze→Silver → Glue Silver→Gold
             → dbt transforms → FinOps cost tracking → freshness check

Schedule: daily at 02:00 UTC
SLA: Gold layer must be fresh within 60 minutes of DAG start
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.slack.operators.slack_webhook import SlackWebhookOperator
from airflow.utils.trigger_rule import TriggerRule

SLACK_CONN_ID    = "slack_webhook_data_alerts"
DBT_PROJECT_DIR  = "/opt/airflow/dbt_project"
DBT_PROFILES_DIR = "/opt/airflow/dbt_profiles"
COST_SCRIPT      = "/opt/airflow/finops/cost_tracker.py"

default_args = {
    "owner":          "data-engineering",
    "depends_on_past": False,
    "retries":         2,
    "retry_delay":     timedelta(minutes=5),
    "sla":             timedelta(hours=1),
}

with DAG(
    dag_id="lakehouse_pipeline",
    default_args=default_args,
    description="Lakehouse pipeline: Bronze → Silver (Iceberg) → Gold (Snowflake) → dbt → FinOps",
    schedule_interval="0 2 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "iceberg", "snowflake", "dbt", "finops"],
) as dag:

    # ── 1. Ingest Bronze ──────────────────────────────────────────────────────
    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=(
            "python /opt/airflow/ingestion/ingest_bronze.py "
            "--date {{ ds }}"
        ),
        env={"BRONZE_BUCKET": os.environ.get("BRONZE_BUCKET", "")},
        doc_md="Downloads UCI retail dataset partition for {{ ds }} and lands to Bronze S3 as Parquet.",
    )

    # ── 2. Glue: Bronze → Silver (Iceberg) ────────────────────────────────────
    bronze_to_silver = GlueJobOperator(
        task_id="bronze_to_silver",
        job_name="lakehouse-bronze-to-silver",
        script_args={
            "--BRONZE_BUCKET": os.environ.get("BRONZE_BUCKET", ""),
            "--SILVER_BUCKET": os.environ.get("SILVER_BUCKET", ""),
        },
        aws_conn_id="aws_default",
        region_name="us-east-1",
        doc_md="Reads Bronze Parquet, applies DQ rules, writes Apache Iceberg Silver tables with Z-ordering.",
    )

    # ── 3. Glue: Silver → Gold (Snowflake) ───────────────────────────────────
    silver_to_gold = GlueJobOperator(
        task_id="silver_to_gold",
        job_name="lakehouse-silver-to-gold",
        script_args={
            "--SILVER_BUCKET":      os.environ.get("SILVER_BUCKET", ""),
            "--SNOWFLAKE_URL":      os.environ.get("SNOWFLAKE_URL", ""),
            "--SNOWFLAKE_USER":     os.environ.get("SNOWFLAKE_USER", ""),
            "--SNOWFLAKE_PASSWORD": os.environ.get("SNOWFLAKE_PASSWORD", ""),
            "--SNOWFLAKE_DATABASE": os.environ.get("SNOWFLAKE_DATABASE", ""),
            "--SNOWFLAKE_WAREHOUSE": os.environ.get("SNOWFLAKE_WAREHOUSE", ""),
        },
        aws_conn_id="aws_default",
        region_name="us-east-1",
        doc_md="Reads Silver Iceberg, builds star schema aggregates + RFM customer segmentation, loads Snowflake.",
    )

    # ── 4. dbt run ────────────────────────────────────────────────────────────
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --profiles-dir {DBT_PROFILES_DIR} "
            "--target prod --select staging+"
        ),
    )

    # ── 5. dbt test ───────────────────────────────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --profiles-dir {DBT_PROFILES_DIR} "
            "--target prod --select staging+ --store-failures"
        ),
    )

    # ── 6. dbt source freshness ───────────────────────────────────────────────
    dbt_freshness = BashOperator(
        task_id="dbt_freshness",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt source freshness --profiles-dir {DBT_PROFILES_DIR} --target prod"
        ),
    )

    # ── 7. Gold layer freshness check ─────────────────────────────────────────
    def check_gold_freshness(**context) -> str:
        import snowflake.connector
        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            database=os.environ["SNOWFLAKE_DATABASE"],
        )
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DATEDIFF('minute', MAX(mart_updated_at), CURRENT_TIMESTAMP())
                FROM MARTS.FCT_DAILY_REVENUE
            """)
            lag_minutes = cur.fetchone()[0] or 999
        conn.close()
        context["ti"].xcom_push(key="gold_lag_minutes", value=lag_minutes)
        return "slack_success" if lag_minutes <= 60 else "gold_sla_breach"

    freshness_check = BranchPythonOperator(
        task_id="freshness_check",
        python_callable=check_gold_freshness,
        provide_context=True,
    )

    # ── 8. FinOps cost tracking ───────────────────────────────────────────────
    track_costs = BashOperator(
        task_id="track_costs",
        bash_command=f"python {COST_SCRIPT} --date {{{{ ds }}}}",
        env={
            "SNOWFLAKE_ACCOUNT":  os.environ.get("SNOWFLAKE_ACCOUNT", ""),
            "SNOWFLAKE_USER":     os.environ.get("SNOWFLAKE_USER", ""),
            "SNOWFLAKE_PASSWORD": os.environ.get("SNOWFLAKE_PASSWORD", ""),
            "SNOWFLAKE_DATABASE": os.environ.get("SNOWFLAKE_DATABASE", ""),
        },
        trigger_rule=TriggerRule.ALL_DONE,  # runs even if upstream fails
        doc_md="Pulls AWS Cost Explorer + Snowflake credits, loads into FINOPS schema.",
    )

    # ── Notifications ─────────────────────────────────────────────────────────
    slack_success = SlackWebhookOperator(
        task_id="slack_success",
        http_conn_id=SLACK_CONN_ID,
        message=(
            ":white_check_mark: *lakehouse_pipeline* succeeded\n"
            ">Date: `{{ ds }}` | Run: `{{ run_id }}`\n"
            ">Gold lag: `{{ ti.xcom_pull(task_ids='freshness_check', key='gold_lag_minutes') }} min`"
        ),
        channel="#data-alerts",
    )

    gold_sla_breach = SlackWebhookOperator(
        task_id="gold_sla_breach",
        http_conn_id=SLACK_CONN_ID,
        message=(
            ":warning: *lakehouse_pipeline* GOLD FRESHNESS SLA BREACH\n"
            ">Gold lag: `{{ ti.xcom_pull(task_ids='freshness_check', key='gold_lag_minutes') }} min` (SLA=60min)\n"
            ">Date: `{{ ds }}`"
        ),
        channel="#data-alerts",
    )

    slack_failure = SlackWebhookOperator(
        task_id="slack_failure",
        http_conn_id=SLACK_CONN_ID,
        message=(
            ":rotating_light: *lakehouse_pipeline* FAILED\n"
            ">Date: `{{ ds }}` | Run: `{{ run_id }}`\n"
            ">Check Airflow logs immediately."
        ),
        channel="#data-alerts",
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    # ── DAG wiring ────────────────────────────────────────────────────────────
    ingest_bronze >> bronze_to_silver >> silver_to_gold
    silver_to_gold >> dbt_run >> dbt_test >> dbt_freshness >> freshness_check
    freshness_check >> [slack_success, gold_sla_breach]
    [slack_success, gold_sla_breach] >> track_costs
    [ingest_bronze, bronze_to_silver, silver_to_gold, dbt_run, dbt_test] >> slack_failure
