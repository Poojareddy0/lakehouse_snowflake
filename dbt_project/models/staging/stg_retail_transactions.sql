{{
  config(
    materialized='view',
    contract={"enforced": true}
  )
}}

with source as (
    select * from {{ source('snowflake_gold', 'retail_transactions') }}
),

cleaned as (
    select
        invoice_id,
        stock_code,
        trim(description)                            as description,
        cast(quantity as integer)                    as quantity,
        cast(invoice_date as timestamp)              as invoice_date,
        cast(invoice_date_dt as date)                as invoice_date_dt,
        cast(invoice_month as date)                  as invoice_month,
        cast(unit_price as numeric(10,2))            as unit_price_usd,
        cast(customer_id as integer)                 as customer_id,
        upper(trim(country))                         as country,
        cast(line_revenue as numeric(12,2))          as line_revenue_usd,
        is_weekend,
        cast(year as integer)                        as year,
        cast(month as integer)                       as month,
        silver_loaded_at,
        current_timestamp()                          as dbt_loaded_at

    from source

    where invoice_id   is not null
      and stock_code   is not null
      and customer_id  is not null
      and quantity     > 0
      and unit_price_usd > 0
)

select * from cleaned
