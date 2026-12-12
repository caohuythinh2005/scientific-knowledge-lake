-- partition-by: publication_year
-- Topic-to-topic citation edges with display names, keyed by the citing publication year.
SELECT e.citing_year AS publication_year, e.citing_topic_id, e.cited_topic_id,
       a.display_name AS citing_topic, b.display_name AS cited_topic,
       e.edge_count
FROM topic_citation_edges AS e
JOIN silver_topics AS a ON a.topic_id = e.citing_topic_id
JOIN silver_topics AS b ON b.topic_id = e.cited_topic_id
