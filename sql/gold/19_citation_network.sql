WITH degree AS (
    SELECT cited_work_id, count(*) AS incoming_cohort_citations
    FROM silver_work_citations
    GROUP BY cited_work_id
)
SELECT d.cited_work_id, d.incoming_cohort_citations, w.primary_topic_id AS cited_topic_id
FROM degree AS d
JOIN silver_works AS w ON w.work_id = d.cited_work_id
