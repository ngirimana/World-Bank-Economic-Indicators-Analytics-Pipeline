-- Singular test: no duplicate (country_code, indicator_code, year) in the staging view.
-- Returns rows only when duplicates exist (fail condition).
SELECT
    country_code,
    indicator_code,
    year,
    count(*) AS n_records
FROM {{ ref('stg_worldbank_indicator_values') }}
GROUP BY country_code, indicator_code, year
HAVING count(*) > 1
