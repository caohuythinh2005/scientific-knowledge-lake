-- Robustness checks behind the analytical findings in the report (cohort 39 GB).
-- The Gold indicators count every work type, so these statements read Silver directly to show
-- which sources drive the largest jumps and how the indicators look on journal articles only.

-- 1. Works per type and source behind the three fastest-growing Gold topics of 2023.
SELECT t.display_name AS topic, coalesce(s.display_name, '(none)') AS source, w.type,
       count(*) AS works
FROM iceberg.silver_39gb.works AS w
JOIN iceberg.silver_39gb.topics AS t ON w.primary_topic_id = t.topic_id
LEFT JOIN iceberg.silver_39gb.sources AS s ON w.primary_source_id = s.source_id
WHERE w.publication_year = 2023
  AND t.display_name IN ('Forest Management and Policy',
                         'Higher Education Governance and Development',
                         'Research Data Management Practices')
GROUP BY 1, 2, 3
ORDER BY works DESC
LIMIT 12;

-- 2. Article-only topic growth from 2019 to 2023, topics with at least 300 articles in 2019.
WITH counts AS (
    SELECT publication_year, primary_topic_id, CAST(count(*) AS double) AS articles
    FROM iceberg.silver_39gb.works
    WHERE type = 'article' AND publication_year IN (2019, 2023)
      AND primary_topic_id IS NOT NULL
    GROUP BY 1, 2
)
SELECT t.display_name, t.field, CAST(a.articles AS bigint) AS articles_2019,
       CAST(b.articles AS bigint) AS articles_2023, round(b.articles / a.articles, 2) AS ratio
FROM counts AS a
JOIN counts AS b ON a.primary_topic_id = b.primary_topic_id
    AND a.publication_year = 2019 AND b.publication_year = 2023
JOIN iceberg.silver_39gb.topics AS t ON t.topic_id = a.primary_topic_id
WHERE a.articles >= 300
ORDER BY ratio DESC, t.display_name
LIMIT 10;

-- 3. Articles per year, the denominator for the article-only growth.
SELECT publication_year, count(*) AS articles
FROM iceberg.silver_39gb.works
WHERE type = 'article' AND publication_year BETWEEN 2015 AND 2024
GROUP BY 1
ORDER BY 1;

-- 4. Country output and the largest collaboration pairs in 2019 and 2023.
SELECT publication_year, country_code, publication_count
FROM iceberg.gold_39gb.country_output
WHERE publication_year IN (2019, 2023) AND country_code IN ('US', 'CN', 'GB', 'DE', 'BE', 'NL')
ORDER BY country_code, publication_year;

-- 5. Belgium and Netherlands co-authored works in 2023 by source and type.
WITH work_country AS (
    SELECT DISTINCT a.work_id, i.country_code
    FROM iceberg.silver_39gb.work_authorships AS a
    JOIN iceberg.silver_39gb.institutions AS i ON a.institution_id = i.institution_id
    WHERE i.country_code IN ('BE', 'NL')
), pair AS (
    SELECT work_id FROM work_country GROUP BY work_id HAVING count(*) = 2
)
SELECT coalesce(s.display_name, '(none)') AS source, w.type, count(*) AS works
FROM pair AS p
JOIN iceberg.silver_39gb.works AS w ON w.work_id = p.work_id
LEFT JOIN iceberg.silver_39gb.sources AS s ON s.source_id = w.primary_source_id
WHERE w.publication_year = 2023
GROUP BY 1, 2
ORDER BY works DESC
LIMIT 5;

-- 6. Open-access share of journal articles per year.
SELECT publication_year, count(*) AS articles,
       round(CAST(count_if(is_oa) AS double) / count(is_oa), 4) AS open_access_share
FROM iceberg.silver_39gb.works
WHERE type = 'article' AND publication_year BETWEEN 2015 AND 2024
GROUP BY 1
ORDER BY 1;
