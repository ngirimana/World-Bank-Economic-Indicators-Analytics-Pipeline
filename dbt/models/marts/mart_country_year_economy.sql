{{
    config(
        materialized='table',
        schema='marts',
        engine='MergeTree()',
        order_by='(country_code, year)',
        partition_by='year'
    )
}}

-- One row per country per year with all five indicators pivoted as columns.
WITH base AS (
    SELECT
        country_code,
        country_name,
        region_name,
        income_level_name,
        year,
        indicator_code,
        value,
        is_aggregate
    FROM {{ ref('stg_worldbank_indicator_values') }}
)

SELECT
    country_code,
    any(country_name)                                               AS country_name,
    any(region_name)                                                AS region_name,
    any(income_level_name)                                          AS income_level_name,
    year,
    maxIf(value, indicator_code = 'SP.POP.TOTL')                   AS population_total,
    maxIf(value, indicator_code = 'NY.GDP.MKTP.CD')                AS gdp_current_usd,
    maxIf(value, indicator_code = 'FP.CPI.TOTL.ZG')                AS inflation_annual_pct,
    maxIf(value, indicator_code = 'SL.UEM.TOTL.ZS')                AS unemployment_total_pct,
    maxIf(value, indicator_code = 'NY.GDP.PCAP.CD')                AS gdp_per_capita_current_usd,
    any(is_aggregate)                                               AS is_aggregate
FROM base
GROUP BY
    country_code,
    year
ORDER BY
    country_code,
    year
