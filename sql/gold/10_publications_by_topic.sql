-- partition-by: publication_year
SELECT w.publication_year, t.topic_id, t.display_name, t.domain,
       count(*) AS publication_count, sum(w.cited_by_count) AS citation_count
FROM silver_works AS w
JOIN silver_work_topics AS wt ON wt.work_id = w.work_id AND wt.is_primary
JOIN silver_topics AS t ON t.topic_id = wt.topic_id
WHERE w.publication_year IS NOT NULL
GROUP BY w.publication_year, t.topic_id, t.display_name, t.domain
