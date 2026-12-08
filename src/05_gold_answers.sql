-- 05_gold_answers.sql  (Person B)
-- Gold star schema -> the three answer tables Q1, Q2, Q3.
-- Run:  uv run python src/run_sql.py src/05_gold_answers.sql
-- In :  s3://${BUCKET}/bigdata_project/gold/{fact_title,dim_date,dim_genre,bridge_title_genre}.parquet
-- Out:  s3://${BUCKET}/bigdata_project/gold/{q1_added_per_year,q2_genre_growth,q3_release_lag}.parquet
-- Q1 and Q3 keep every year (the report focuses on 2016-2020; 2021 is a partial year).
-- Titles added before their release year (negative lag_years) are KEPT, as agreed in the group.

CREATE OR REPLACE TEMP TABLE fact_title         AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/fact_title.parquet');
CREATE OR REPLACE TEMP TABLE dim_date           AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/dim_date.parquet');
CREATE OR REPLACE TEMP TABLE dim_genre          AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/dim_genre.parquet');
CREATE OR REPLACE TEMP TABLE bridge_title_genre AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/bridge_title_genre.parquet');

-- Q1: how many movies and TV shows were added each year?
CREATE OR REPLACE TEMP TABLE q1_added_per_year AS
SELECT d.year AS year_added,
       f.type,
       count(*) AS nb_titles
FROM fact_title f
JOIN dim_date d ON d.date_key = f.date_key
GROUP BY d.year, f.type
ORDER BY year_added, f.type;

-- Q2: which genres grew the most between 2016 and 2020 (titles added per genre)?
-- pct_growth is NULL when the genre had no title in 2016 (division by zero avoided).
CREATE OR REPLACE TEMP TABLE q2_genre_growth AS
SELECT g.genre_name,
       count(*) FILTER (WHERE d.year = 2016) AS nb_2016,
       count(*) FILTER (WHERE d.year = 2020) AS nb_2020,
       count(*) FILTER (WHERE d.year = 2020)
         - count(*) FILTER (WHERE d.year = 2016) AS absolute_growth,
       round(100.0 * (count(*) FILTER (WHERE d.year = 2020)
                      - count(*) FILTER (WHERE d.year = 2016))
             / NULLIF(count(*) FILTER (WHERE d.year = 2016), 0), 1) AS pct_growth
FROM bridge_title_genre b
JOIN fact_title f ON f.show_id  = b.show_id
JOIN dim_date   d ON d.date_key = f.date_key
JOIN dim_genre  g ON g.genre_id = b.genre_id
WHERE d.year IN (2016, 2020)
GROUP BY g.genre_name
ORDER BY absolute_growth DESC, g.genre_name;

-- Q3: is Netflix adding more recent content? Gap between year added and release year.
CREATE OR REPLACE TEMP TABLE q3_release_lag AS
SELECT d.year AS year_added,
       f.type,
       count(*)                   AS nb_titles,
       round(avg(f.lag_years), 2) AS avg_lag_years,
       round(median(f.lag_years), 2) AS median_lag_years
FROM fact_title f
JOIN dim_date d ON d.date_key = f.date_key
GROUP BY d.year, f.type
ORDER BY year_added, f.type;

COPY q1_added_per_year TO 's3://${BUCKET}/bigdata_project/gold/q1_added_per_year.parquet' (FORMAT parquet);
COPY q2_genre_growth   TO 's3://${BUCKET}/bigdata_project/gold/q2_genre_growth.parquet'   (FORMAT parquet);
COPY q3_release_lag    TO 's3://${BUCKET}/bigdata_project/gold/q3_release_lag.parquet'    (FORMAT parquet);

-- ## Q1: titles added per year and type
SELECT * FROM q1_added_per_year ORDER BY year_added, type;

-- ## Q2: top 15 genres by absolute growth, 2016 -> 2020
SELECT * FROM q2_genre_growth ORDER BY absolute_growth DESC, genre_name LIMIT 15;

-- ## Q3: average gap between release year and year added
SELECT * FROM q3_release_lag ORDER BY year_added, type;
