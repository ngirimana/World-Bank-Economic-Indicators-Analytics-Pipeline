{{
    config(
        materialized='view',
        schema='staging'
    )
}}

WITH source AS (
    SELECT
        trim(country_code)                          AS country_code,
        trim(country_name)                          AS country_name,
        trim(region_code)                           AS region_code,
        trim(region_name)                           AS region_name,
        trim(income_level_code)                     AS income_level_code,
        trim(income_level_name)                     AS income_level_name,
        trim(indicator_code)                        AS indicator_code,
        trim(indicator_name)                        AS indicator_name,
        toUInt16(year)                              AS year,
        value,
        fetched_at,
        replicated_at
    FROM {{ source('worldbank_analytics', 'raw_worldbank_indicator_values') }}
    WHERE
        country_code  != ''
        AND indicator_code != ''
        AND year BETWEEN 2000 AND 2024
),

cleaned AS (
    SELECT
        country_code,
        country_name,
        region_code,
        region_name,
        income_level_code,
        income_level_name,
        indicator_code,
        -- Human-readable indicator label for dashboards
        CASE indicator_code
            WHEN 'SP.POP.TOTL'     THEN 'Population Total'
            WHEN 'NY.GDP.MKTP.CD'  THEN 'GDP Current USD'
            WHEN 'FP.CPI.TOTL.ZG'  THEN 'Inflation Annual Pct'
            WHEN 'SL.UEM.TOTL.ZS'  THEN 'Unemployment Total Pct'
            WHEN 'NY.GDP.PCAP.CD'  THEN 'GDP Per Capita Current USD'
            ELSE indicator_name
        END                                         AS indicator_label,
        year,
        toFloat64OrNull(toString(value))            AS value,
        -- Aggregates (non-sovereign) use income/region group codes with no ISO-3 alpha
        -- WB uses 3-char codes for countries and longer/mixed codes for aggregates
        length(country_code) != 3
            OR income_level_code = ''               AS is_aggregate,
        toDateTime(replicated_at)                   AS transformed_at
    FROM source
)

SELECT * FROM cleaned
