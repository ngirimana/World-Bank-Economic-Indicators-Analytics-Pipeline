{{
    config(
        materialized='table',
        schema='marts',
        engine='MergeTree()',
        order_by='(country_code, year)',
        partition_by='year'
    )
}}

-- ML-ready feature table with year-over-year growth rates, lags, and rolling averages.
-- Uses only ClickHouse-compatible window functions.
WITH economy AS (
    SELECT
        country_code,
        country_name,
        region_name,
        income_level_name,
        year,
        population_total,
        gdp_current_usd,
        gdp_per_capita_current_usd,
        inflation_annual_pct,
        unemployment_total_pct,
        is_aggregate
    FROM {{ ref('mart_country_year_economy') }}
),

with_lag AS (
    SELECT
        *,
        -- Previous year values via lagInFrame (ClickHouse window function)
        lagInFrame(population_total)        OVER w  AS population_prev_year,
        lagInFrame(gdp_current_usd)         OVER w  AS gdp_prev_year,
        lagInFrame(gdp_per_capita_current_usd) OVER w AS gdp_per_capita_prev_year,
        lagInFrame(inflation_annual_pct, 1) OVER w  AS inflation_lag_1_year,
        lagInFrame(unemployment_total_pct, 1) OVER w AS unemployment_lag_1_year,
        lagInFrame(gdp_per_capita_current_usd, 1) OVER w AS gdp_per_capita_lag_1_year,

        -- Rolling 3-year averages (standard avg window function)
        avg(gdp_per_capita_current_usd) OVER w3 AS rolling_3_year_avg_gdp_per_capita,
        avg(inflation_annual_pct)       OVER w3 AS rolling_3_year_avg_inflation,
        avg(unemployment_total_pct)     OVER w3 AS rolling_3_year_avg_unemployment
    FROM economy
    WINDOW
        w  AS (PARTITION BY country_code ORDER BY year ASC
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
        w3 AS (PARTITION BY country_code ORDER BY year ASC
               ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
)

SELECT
    country_code,
    country_name,
    region_name,
    income_level_name,
    year,
    population_total,
    gdp_current_usd,
    gdp_per_capita_current_usd,
    inflation_annual_pct,
    unemployment_total_pct,

    -- Year-over-year growth rates (%)
    if(
        population_prev_year IS NOT NULL AND population_prev_year != 0,
        round((population_total - population_prev_year) / abs(population_prev_year) * 100, 4),
        NULL
    )                                               AS population_growth_pct,

    if(
        gdp_prev_year IS NOT NULL AND gdp_prev_year != 0,
        round((gdp_current_usd - gdp_prev_year) / abs(gdp_prev_year) * 100, 4),
        NULL
    )                                               AS gdp_growth_pct,

    if(
        gdp_per_capita_prev_year IS NOT NULL AND gdp_per_capita_prev_year != 0,
        round((gdp_per_capita_current_usd - gdp_per_capita_prev_year) / abs(gdp_per_capita_prev_year) * 100, 4),
        NULL
    )                                               AS gdp_per_capita_growth_pct,

    inflation_lag_1_year,
    unemployment_lag_1_year,
    gdp_per_capita_lag_1_year,
    rolling_3_year_avg_gdp_per_capita,
    rolling_3_year_avg_inflation,
    rolling_3_year_avg_unemployment,
    is_aggregate
FROM with_lag
ORDER BY country_code, year
