-- partition-by: citing_year
SELECT e.citing_year, a.primary_topic_id AS citing_topic_id,
       b.primary_topic_id AS cited_topic_id, count(*) AS edge_count
FROM silver_work_citations AS e
JOIN silver_works AS a ON a.work_id = e.citing_work_id
JOIN silver_works AS b ON b.work_id = e.cited_work_id
WHERE a.publication_year IS NOT NULL
  AND a.primary_topic_id IS NOT NULL AND b.primary_topic_id IS NOT NULL
GROUP BY e.citing_year, a.primary_topic_id, b.primary_topic_id
