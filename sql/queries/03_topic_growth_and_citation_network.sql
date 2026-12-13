SELECT publication_year, topic_id, display_name, publication_count, previous_count, growth_rate
FROM iceberg.serving.topic_growth
WHERE is_emerging
ORDER BY publication_year DESC, growth_rate DESC, topic_id
LIMIT 50;

SELECT citing_topic, cited_topic, edge_count
FROM iceberg.serving.citation_topic_pairs
WHERE publication_year = 2023
ORDER BY edge_count DESC, citing_topic_id, cited_topic_id
LIMIT 30;
