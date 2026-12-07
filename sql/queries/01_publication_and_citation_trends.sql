SELECT publication_year, topic_id, display_name, domain, publication_count, citation_count
FROM iceberg.gold.publications_by_topic
WHERE publication_year BETWEEN 2019 AND 2024
ORDER BY publication_year, publication_count DESC, topic_id;

SELECT publication_year,
    CASE citation_band
        WHEN -1 THEN 'Unknown'
        WHEN 0 THEN '0'
        WHEN 1 THEN '1–9'
        WHEN 2 THEN '10–49'
        WHEN 3 THEN '50–99'
        ELSE '100+'
    END AS citations,
    publication_count
FROM iceberg.gold.citation_distribution
ORDER BY publication_year, citation_band;
