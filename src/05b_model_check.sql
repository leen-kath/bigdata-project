-- 05b_model_check.sql  (Person B)
-- Integrity checks on the gold star schema, DuckDB
-- Run: uv run python src/run_sql.py src/05b_model_check.sql
-- Every check must give n_problems = 0.

CREATE OR REPLACE TEMP TABLE fact_title         AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/fact_title.parquet');
CREATE OR REPLACE TEMP TABLE dim_date           AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/dim_date.parquet');
CREATE OR REPLACE TEMP TABLE dim_genre          AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/dim_genre.parquet');
CREATE OR REPLACE TEMP TABLE bridge_title_genre AS SELECT * FROM read_parquet('s3://${BUCKET}/bigdata_project/gold/bridge_title_genre.parquet');

-- ## Model check: every line must show n_problems = 0
SELECT 'bridge.show_id without a title in fact_title' AS check_name, count(*) AS n_problems
FROM bridge_title_genre b
WHERE NOT EXISTS (SELECT 1 FROM fact_title f WHERE f.show_id = b.show_id)
UNION ALL
SELECT 'bridge.genre_id without a genre in dim_genre', count(*)
FROM bridge_title_genre b
WHERE NOT EXISTS (SELECT 1 FROM dim_genre g WHERE g.genre_id = b.genre_id)
UNION ALL
SELECT 'fact_title.date_key without a date in dim_date', count(*)
FROM fact_title f
WHERE NOT EXISTS (SELECT 1 FROM dim_date d WHERE d.date_key = f.date_key)
UNION ALL
SELECT 'duplicate show_id in fact_title', count(*) - count(DISTINCT show_id)
FROM fact_title
UNION ALL
SELECT 'duplicate (show_id, genre_id) in bridge', count(*) - count(DISTINCT (show_id, genre_id))
FROM bridge_title_genre
UNION ALL
SELECT 'titles without any genre', count(*)
FROM fact_title f
WHERE NOT EXISTS (SELECT 1 FROM bridge_title_genre b WHERE b.show_id = f.show_id);
