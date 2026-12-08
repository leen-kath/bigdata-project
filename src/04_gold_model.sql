-- 04_gold_model.sql  (Person B)
-- Silver -> gold star schema, DuckDB
-- Run: uv run python src/run_sql.py src/04_gold_model.sql
-- In : s3://${BUCKET}/bigdata_project/silver/netflix_clean.parquet
-- Out: s3://${BUCKET}/bigdata_project/gold/{fact_title,dim_date,dim_genre,bridge_title_genre}.parquet

CREATE OR REPLACE TEMP TABLE silver AS
SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/silver/netflix_clean.parquet');

-- Dimension: dates (one row per distinct date_added), key = YYYYMMDD.
CREATE OR REPLACE TEMP TABLE dim_date AS
SELECT DISTINCT
    CAST(strftime(date_added, '%Y%m%d') AS INTEGER) AS date_key,
    year(date_added)                                AS year,
    month(date_added)                               AS month
FROM silver;

-- Fact: one row per title. lag_years = year added - release year.
CREATE OR REPLACE TEMP TABLE fact_title AS
SELECT
    show_id,
    type,
    CAST(strftime(date_added, '%Y%m%d') AS INTEGER) AS date_key,
    release_year,
    year(date_added) - release_year                 AS lag_years,
    duration_min,
    nb_seasons,
    rating
FROM silver;

-- listed_in holds several genres in one cell ("Dramas, International Movies"): one row per genre.
CREATE OR REPLACE TEMP TABLE title_genre AS
SELECT DISTINCT show_id, genre_name
FROM (
    SELECT show_id, TRIM(unnest(string_split(listed_in, ','))) AS genre_name
    FROM silver
    WHERE listed_in IS NOT NULL
)
WHERE genre_name <> '';

CREATE OR REPLACE TEMP TABLE dim_genre AS
SELECT row_number() OVER (ORDER BY genre_name) AS genre_id, genre_name
FROM (SELECT DISTINCT genre_name FROM title_genre);

CREATE OR REPLACE TEMP TABLE bridge_title_genre AS
SELECT tg.show_id, dg.genre_id
FROM title_genre tg
JOIN dim_genre dg ON dg.genre_name = tg.genre_name;

COPY fact_title         TO 's3://${BUCKET}/bigdata_project/gold/fact_title.parquet'         (FORMAT parquet);
COPY dim_date           TO 's3://${BUCKET}/bigdata_project/gold/dim_date.parquet'           (FORMAT parquet);
COPY dim_genre          TO 's3://${BUCKET}/bigdata_project/gold/dim_genre.parquet'          (FORMAT parquet);
COPY bridge_title_genre TO 's3://${BUCKET}/bigdata_project/gold/bridge_title_genre.parquet' (FORMAT parquet);

-- ## Gold tables written (row counts)
SELECT 'fact_title' AS gold_table, count(*) AS n FROM fact_title
UNION ALL SELECT 'dim_date',           count(*) FROM dim_date
UNION ALL SELECT 'dim_genre',          count(*) FROM dim_genre
UNION ALL SELECT 'bridge_title_genre', count(*) FROM bridge_title_genre;
