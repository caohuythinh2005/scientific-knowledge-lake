-- partition-by: publication_year
WITH prior AS (
    SELECT publication_year, topic_id, display_name, domain, publication_count, citation_count,
           lag(publication_count) OVER (PARTITION BY topic_id ORDER BY publication_year) AS previous_count,
           lag(publication_year) OVER (PARTITION BY topic_id ORDER BY publication_year) AS previous_year
    FROM publications_by_topic
), growth AS (
    SELECT publication_year, topic_id, display_name, domain, publication_count, citation_count,
           previous_count, previous_year,
           CASE WHEN previous_year = publication_year - 1
               THEN publication_count / previous_count - 1
           END AS growth_rate
    FROM prior
)
SELECT publication_year, topic_id, display_name, domain, publication_count, citation_count,
       previous_count, previous_year, growth_rate,
       coalesce(growth_rate >= 0.25 AND previous_count >= 20, false) AS is_emerging
FROM growth
