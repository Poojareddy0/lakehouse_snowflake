{{
  config(
    materialized='table',
    schema='finops',
    contract={"enforced": true}
  )
}}

/*
  finops_pipeline_costs
  Unified cost view combining AWS + Snowflake costs per pipeline run date.
  Used for the FinOps dashboard — shows daily pipeline spend and trend.

  This is the rare skill that differentiates this project:
  most engineers build pipelines but never measure what they cost.
*/

with aws_costs as (
    select
        cast(cost_date as date)         as cost_date,
        aws_service,
        cost_usd,
        'AWS'                           as cloud_provider
    from {{ source('finops', 'aws_daily_costs') }}
),

snowflake_costs as (
    select
        cast(cost_date as date)         as cost_date,
        warehouse_name                  as aws_service,
        estimated_cost_usd              as cost_usd,
        'SNOWFLAKE'                     as cloud_provider
    from {{ source('finops', 'snowflake_daily_costs') }}
),

combined as (
    select * from aws_costs
    union all
    select * from snowflake_costs
),

daily_totals as (
    select
        cost_date,
        cloud_provider,
        aws_service                                      as service_name,
        cost_usd,

        -- Rolling 7-day average for trend
        avg(cost_usd) over (
            partition by aws_service
            order by cost_date
            rows between 6 preceding and current row
        )                                                as cost_7d_avg_usd,

        -- Day-over-day change
        cost_usd - lag(cost_usd) over (
            partition by aws_service
            order by cost_date
        )                                                as day_over_day_change_usd,

        -- Cost spike flag (>2x 7-day average)
        cost_usd > 2 * avg(cost_usd) over (
            partition by aws_service
            order by cost_date
            rows between 6 preceding and current row
        )                                                as is_cost_spike,

        current_timestamp()                              as mart_updated_at

    from combined
)

select * from daily_totals
order by cost_date desc, cost_usd desc
