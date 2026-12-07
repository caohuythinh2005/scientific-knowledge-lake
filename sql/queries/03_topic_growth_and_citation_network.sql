SELECT publication_year, topic_id, display_name, publication_count, previous_count, growth_rate
FROM iceberg.gold.topic_growth
WHERE is_emerging
ORDER BY publication_year DESC, growth_rate DESC, topic_id
LIMIT 50;

SELECT a.display_name AS citing_topic, b.display_name AS cited_topic, e.edge_count
FROM iceberg.gold.topic_citation_edges AS e
JOIN iceberg.silver.topics AS a ON e.citing_topic_id = a.topic_id
JOIN iceberg.silver.topics AS b ON e.cited_topic_id = b.topic_id
WHERE e.citing_year = 2023
ORDER BY e.edge_count DESC, e.citing_topic_id, e.cited_topic_id
LIMIT 30;
