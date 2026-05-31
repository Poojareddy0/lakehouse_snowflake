{{
  config(
    materialized='incremental',
    unique_key=['revenue_date', 'country'],
    incremental_strategy='merge',
    on_schema_change='sync_all_columns',
    contract={"enforced": true},
    post_hook="ALTER WAREHOUSE {{ var('warehouse_name', 'LAKEHOUSE_WH') }} SUSPEND"
  )
}}

/*
  fct_daily_revenue
  Daily revenue fact table with country-level aggregation.
  Incremental merge on revenue_date + country — safe to rerun.

  Post-hook suspends the warehouse after each run — FinOps best practice.
*/

with transactions as (
    select * from {{ ref('stg_retail_transactions') }}

    {% if is_incremental() %}
    where silver_loaded_at > (select max(silver_loaded_at) from {{ this }})
    {% endif %}
),

daily_agg as (
    select
        invoice_date_dt                                  as revenue_date,
        country,
        year,
        month,

        -- Volume metrics
        count(distinct invoice_id)                       as order_count,
        count(distinct customer_id)                      as unique_customers,
        sum(quantity)                                    as total_units_sold,

        -- Revenue metrics
        sum(line_revenue_usd)                            as total_revenue_usd,
        avg(line_revenue_usd)                            as avg_order_value_usd,
        max(line_revenue_usd)                            as max_order_value_usd,
        min(line_revenue_usd)                            as min_order_value_usd,

        -- Derived
        sum(line_revenue_usd) / nullif(count(distinct customer_id), 0)
                                                         as revenue_per_customer_usd,
        count(distinct invoice_id) / nullif(count(distinct customer_id), 0)
                                                         as orders_per_customer,

        -- Weekend flag (majority of orders in day)
        sum(case when is_weekend then 1 else 0 end) * 1.0
            / nullif(count(*), 0) > 0.5                 as is_weekend_dominated,

        -- Audit
        max(silver_loaded_at)                            as source_loaded_at,
        current_timestamp()                              as mart_updated_at

    from transactions
    group by 1, 2, 3, 4
)

select * from daily_agg
