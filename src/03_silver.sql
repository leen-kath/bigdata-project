-- 03_silver.sql  (Person B)
-- Bronze (raw CSV) -> silver (clean Parquet), DuckDB
-- Run: uv run python src/run_sql.py src/03_silver.sql
-- In : ${RAW_PATH}
-- Out: s3://${BUCKET}/bigdata_project/silver/netflix_clean.parquet

-- Everything is read as text first, so nothing is silently converted or lost.
CREATE OR REPLACE TEMP TABLE raw AS
SELECT *
FROM read_csv('${RAW_PATH}',
              header = true, all_varchar = true, quote = '"', escape = '"');

-- Trim spaces and turn empty strings into NULL.
CREATE OR REPLACE TEMP MACRO clean(x) AS NULLIF(TRIM(x), '');

-- Step 1: trim, parse date_added, move a duration found in the rating column back to duration.
CREATE OR REPLACE TEMP TABLE staged AS
SELECT
    clean(show_id)                                              AS show_id,
    clean(type)                                                 AS type,
    clean(title)                                                AS title,
    clean(director)                                             AS director,
    clean("cast")                                               AS "cast",
    clean(country)                                              AS country,
    TRY_STRPTIME(clean(date_added), '%B %d, %Y')::DATE          AS date_added,
    TRY_CAST(clean(release_year) AS INTEGER)                    AS release_year,
    CASE WHEN regexp_matches(clean(rating), '^\d+ min$')
         THEN NULL ELSE clean(rating) END                       AS rating,
    CASE WHEN regexp_matches(clean(rating), '^\d+ min$') AND clean(duration) IS NULL
         THEN clean(rating) ELSE clean(duration) END            AS duration,
    clean(listed_in)                                            AS listed_in,
    clean(description)                                          AS description
FROM raw;

-- Step 2: one row per show_id.
CREATE OR REPLACE TEMP TABLE dedup AS
SELECT *
FROM staged
QUALIFY row_number() OVER (PARTITION BY show_id ORDER BY date_added NULLS LAST) = 1;

-- Step 3: split duration into minutes (movies) / seasons (shows), drop rows with no usable date.
CREATE OR REPLACE TEMP TABLE silver AS
SELECT
    show_id, type, title, director, "cast", country, date_added, release_year, rating,
    CASE WHEN duration LIKE '% min'     THEN CAST(regexp_extract(duration, '(\d+)', 1) AS INTEGER) END AS duration_min,
    CASE WHEN duration LIKE '%Season%'  THEN CAST(regexp_extract(duration, '(\d+)', 1) AS INTEGER) END AS nb_seasons,
    listed_in, description
FROM dedup
WHERE date_added IS NOT NULL;

COPY silver TO 's3://${BUCKET}/bigdata_project/silver/netflix_clean.parquet' (FORMAT parquet);

-- ## Silver audit: every number here goes in the report (data quality section)
SELECT 'rows_raw' AS metric, count(*) AS n FROM raw
UNION ALL SELECT 'date_added_empty',
    count(*) FROM raw WHERE clean(date_added) IS NULL
UNION ALL SELECT 'date_added_not_parsable (non empty)',
    count(*) FROM raw WHERE clean(date_added) IS NOT NULL
                        AND TRY_STRPTIME(clean(date_added), '%B %d, %Y') IS NULL
UNION ALL SELECT 'date_added_with_extra_spaces',
    count(*) FROM raw WHERE date_added IS NOT NULL AND date_added <> TRIM(date_added)
UNION ALL SELECT 'rating_contained_a_duration',
    count(*) FROM raw WHERE regexp_matches(clean(rating), '^\d+ min$')
UNION ALL SELECT 'duplicate_show_id_removed',
    (SELECT count(*) FROM staged) - (SELECT count(*) FROM dedup)
UNION ALL SELECT 'rows_dropped_no_date',
    (SELECT count(*) FROM dedup) - (SELECT count(*) FROM silver)
UNION ALL SELECT 'rows_silver', count(*) FROM silver;
