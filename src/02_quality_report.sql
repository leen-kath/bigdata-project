-- 02_quality_report.sql  (Person A)
-- Counts every data quality issue in the RAW Netflix CSV (bronze), before any cleaning.
-- Run:  uv run python src/run_sql.py src/02_quality_report.sql
-- Every column is read as text (all_varchar) so we see the raw values exactly as they are.

CREATE OR REPLACE VIEW raw AS
SELECT * FROM read_csv('${RAW_PATH}', header = true, all_varchar = true);

-- ## 1. Volume: total rows, distinct show_id, duplicate show_id
SELECT count(*)                           AS total_rows,
       count(DISTINCT show_id)            AS distinct_show_id,
       count(*) - count(DISTINCT show_id) AS duplicate_show_id
FROM raw;

-- ## 2. Fully duplicated rows (same values in every column)
SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT * FROM raw)) AS fully_duplicated_rows
FROM raw;

-- ## 3. Missing values per column (NULL or blank)
SELECT 'director'     AS col, count(*) FILTER (WHERE nullif(trim(director), '')     IS NULL) AS nb_missing FROM raw UNION ALL
SELECT 'cast',               count(*) FILTER (WHERE nullif(trim("cast"), '')       IS NULL) FROM raw UNION ALL
SELECT 'country',            count(*) FILTER (WHERE nullif(trim(country), '')      IS NULL) FROM raw UNION ALL
SELECT 'date_added',         count(*) FILTER (WHERE nullif(trim(date_added), '')   IS NULL) FROM raw UNION ALL
SELECT 'rating',             count(*) FILTER (WHERE nullif(trim(rating), '')       IS NULL) FROM raw UNION ALL
SELECT 'duration',           count(*) FILTER (WHERE nullif(trim(duration), '')     IS NULL) FROM raw UNION ALL
SELECT 'release_year',       count(*) FILTER (WHERE nullif(trim(release_year), '') IS NULL) FROM raw UNION ALL
SELECT 'listed_in',          count(*) FILTER (WHERE nullif(trim(listed_in), '')    IS NULL) FROM raw
ORDER BY nb_missing DESC;

-- ## 4. date_added: extra spaces (leading / trailing)
SELECT count(*) FILTER (WHERE date_added LIKE ' %') AS leading_space,
       count(*) FILTER (WHERE date_added LIKE '% ') AS trailing_space,
       count(*) FILTER (WHERE date_added <> trim(date_added)) AS any_extra_space
FROM raw;

-- ## 4b. Examples of date_added with extra spaces (quotes show the spaces)
SELECT show_id, '"' || date_added || '"' AS date_added_raw
FROM raw
WHERE date_added <> trim(date_added)
LIMIT 5;

-- ## 5. date_added that cannot be parsed as a date (after trimming), excluding empty ones
SELECT count(*) AS unparseable_dates
FROM raw
WHERE nullif(trim(date_added), '') IS NOT NULL
  AND try_strptime(trim(date_added), '%B %d, %Y') IS NULL;

-- ## 5b. Examples of unparseable dates
SELECT show_id, date_added
FROM raw
WHERE nullif(trim(date_added), '') IS NOT NULL
  AND try_strptime(trim(date_added), '%B %d, %Y') IS NULL
LIMIT 5;

-- ## 6. rating column containing a duration (e.g. '74 min')
SELECT show_id, title, rating, duration
FROM raw
WHERE rating ILIKE '%min%';

-- ## 7. duration: unit per type (Movie should be 'min', TV Show should be 'Season(s)')
SELECT type,
       CASE WHEN duration ILIKE '%min%'    THEN 'min'
            WHEN duration ILIKE '%season%' THEN 'season(s)'
            WHEN nullif(trim(duration), '') IS NULL THEN 'missing'
            ELSE 'other' END AS duration_unit,
       count(*) AS nb_rows
FROM raw
GROUP BY ALL
ORDER BY type, duration_unit;

-- ## 8. Multi-valued cells (several comma-separated values in one cell)
SELECT count(*) FILTER (WHERE listed_in LIKE '%,%') AS listed_in_multi,
       count(*) FILTER (WHERE country   LIKE '%,%') AS country_multi,
       count(*) FILTER (WHERE "cast"    LIKE '%,%') AS cast_multi
FROM raw;

-- ## 9. Distinct genres once listed_in is split (preview of dim_genre size)
SELECT count(DISTINCT trim(g)) AS distinct_genres
FROM (SELECT unnest(string_split(listed_in, ',')) AS g FROM raw);

-- ## 10. Unexpected values in type (should only be 'Movie' and 'TV Show')
SELECT type, count(*) AS nb_rows
FROM raw
GROUP BY type
ORDER BY nb_rows DESC;

-- ## 11. Titles added to Netflix BEFORE their release year (impossible, should be 0)
SELECT count(*) AS added_before_release
FROM raw
WHERE try_strptime(trim(date_added), '%B %d, %Y') IS NOT NULL
  AND year(try_strptime(trim(date_added), '%B %d, %Y')) < try_cast(release_year AS INTEGER);

-- ## 11b. Examples
SELECT show_id, title, release_year, trim(date_added) AS date_added
FROM raw
WHERE try_strptime(trim(date_added), '%B %d, %Y') IS NOT NULL
  AND year(try_strptime(trim(date_added), '%B %d, %Y')) < try_cast(release_year AS INTEGER)
LIMIT 5;

-- ## 12. Titles per year added (raw, after trimming) - helps justify the 2016-2020 window
SELECT year(try_strptime(trim(date_added), '%B %d, %Y')) AS year_added,
       count(*) AS nb_titles
FROM raw
GROUP BY ALL
ORDER BY year_added;
