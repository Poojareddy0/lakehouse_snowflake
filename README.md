# Cloud-Native Data Lakehouse with FinOps

Production-grade Medallion data lakehouse on AWS using Apache Iceberg as the open table format, with Snowflake as the Gold analytics layer and a FinOps instrumentation layer that tracks pipeline cost per day down to the service level.

[![CI](https://github.com/your-username/lakehouse-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/your-username/lakehouse-pipeline/actions)

---

## Architecture

```
UCI Online Retail Dataset (500K+ transactions)
        │
        ▼ (daily at 02:00 UTC)
Python Ingestion → S3 Bronze
  ├── Pydantic schema validation
  ├── Parquet with Snappy compression
  └── Partitioned: year/month/day
        │
        ▼
AWS Glue 4.0 — Bronze → Silver
  ├── Apache Iceberg table format
  │     ├── Time travel (query AS OF any snapshot)
  │     ├── Schema evolution (add columns without rewrite)
  │     ├── Partition pruning (skip irrelevant files)
  │     └── Z-ordering on customer_id
  ├── Data quality rules (5 filters, DQ log written to S3)
  └── MERGE for idempotent writes
        │
        ▼
AWS Glue 4.0 — Silver → Gold (Snowflake)
  ├── fct_daily_revenue    — daily revenue by country
  ├── fct_product_velocity — product performance + velocity
  └── dim_customers        — RFM segmentation (Champions/Loyal/At-Risk/Churned)
        │
        ▼
dbt (Snowflake target)
  ├── staging/  — type casting, contracts
  ├── marts/    — incremental revenue fact, finops cost fact
  └── finops/   — unified AWS + Snowflake cost dashboard
        │
        ▼
FinOps Tracker
  ├── AWS Cost Explorer API — cost per service per day
  ├── Snowflake ACCOUNT_USAGE — credits per warehouse
  └── Cost spike detection (>2x 7-day average = alert)
```

---

## Key Technical Decisions

| Decision | Choice | Why |
|---|---|---|
| Table format | Apache Iceberg | Time travel, schema evolution, partition pruning — without rewriting data |
| Silver partitioning | year/month | Efficient for monthly analytics queries; evolve to day if needed |
| Z-ordering | customer_id | Customer queries skip 70-80% of files — direct cost reduction |
| Gold layer | Snowflake | SQL-native analytics, auto-suspend warehouse = pay only when querying |
| FinOps | Cost Explorer API + Snowflake credits | Engineers who can't measure pipeline cost can't optimize it |
| Warehouse auto-suspend | 60 seconds | Snowflake credits stop immediately after dbt run completes |
| dbt post-hook | SUSPEND warehouse | Belt-and-suspenders: forces warehouse off after every model run |

---

## FinOps — Cost Optimization Techniques

| Technique | Implementation | Estimated Saving |
|---|---|---|
| Iceberg partition pruning | Predicates push down to file level | 60-80% scan reduction |
| Z-ordering on customer_id | Co-locates customer data, fewer file reads | 40-60% for customer queries |
| S3 lifecycle tiering | Bronze → Standard-IA (30d) → Glacier (90d) | ~70% storage cost reduction |
| Snowflake auto-suspend (60s) | Warehouse suspends after idle | Eliminates idle credit burn |
| dbt warehouse post-hook | Explicit SUSPEND after each run | Catches cases auto-suspend misses |
| Glue G.1X workers (2) | Minimum needed for this data volume | Right-sized, not over-provisioned |

---

## Apache Iceberg Features Demonstrated

```sql
-- Time travel: query Silver as it looked 7 days ago
SELECT * FROM glue_catalog.silver.retail_transactions
TIMESTAMP AS OF (current_timestamp() - INTERVAL 7 DAYS)
WHERE country = 'United Kingdom';

-- Schema evolution: add column without rewriting data
ALTER TABLE glue_catalog.silver.retail_transactions
ADD COLUMN loyalty_points BIGINT;

-- Partition evolution: switch to day partitioning
ALTER TABLE glue_catalog.silver.retail_transactions
ADD PARTITION FIELD days(invoice_date);

-- Snapshot history
SELECT * FROM glue_catalog.silver.retail_transactions.history;
```

---

## RFM Customer Segmentation

| Segment | RFM Score | Description |
|---|---|---|
| CHAMPIONS | 13-15 | Bought recently, buy often, spend the most |
| LOYAL | 10-12 | Consistent buyers with high lifetime value |
| POTENTIAL | 7-9 | Recent buyers who haven't hit their potential |
| AT_RISK | 5-6 | Used to buy often but haven't recently |
| CHURNED | 3-4 | Lost customers — haven't bought in 180+ days |

---

## Project Structure

```
lakehouse-pipeline/
├── infra/                 # Terraform — S3, Glue, Snowflake, CloudWatch, SNS
├── ingestion/             # Bronze ingestion — UCI retail dataset → S3 Parquet
├── glue_jobs/
│   ├── bronze_to_silver.py  # Iceberg DQ + MERGE + Z-ordering
│   └── silver_to_gold.py    # Star schema + RFM → Snowflake
├── dbt_project/           # dbt staging + marts + finops models with contracts
├── finops/                # Cost Explorer + Snowflake credits tracker
├── airflow/               # Daily pipeline DAG with SLA + FinOps task
└── .github/workflows/     # CI (lint + dbt test) + CD (Terraform, manual)
```

---

## Getting Started

```bash
git clone https://github.com/your-username/lakehouse-pipeline
cd lakehouse-pipeline
make setup

# Start local stack (Spark + Airflow)
docker compose up -d

# Run ingestion locally
make ingest

# Run dbt
make dbt-run && make dbt-test

# Check costs
make costs
```

---

## Stack

**Storage:** AWS S3 (Bronze/Silver/Gold) · Apache Iceberg  
**Processing:** AWS Glue 4.0 · PySpark  
**Analytics:** Snowflake Serverless · dbt  
**Orchestration:** Apache Airflow  
**FinOps:** AWS Cost Explorer API · Snowflake ACCOUNT_USAGE  
**Infrastructure:** Terraform · GitHub Actions  
**Language:** Python 3.11
