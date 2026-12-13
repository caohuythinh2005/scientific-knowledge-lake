-- Interactive Trino queries over the serving schema (views over one Gold cohort).
-- Check which cohort is served: SELECT cohort, dataset_id FROM iceberg.serving.serving_cohort;
SELECT publication_year, topic_id, display_name, domain, publication_count, citation_count
FROM iceberg.serving.publications_by_topic
WHERE publication_year BETWEEN 2019 AND 2024
ORDER BY publication_year, publication_count DESC, topic_id;

SELECT publication_year, citation_band, publication_count
FROM iceberg.serving.citation_bands
ORDER BY publication_year, band_order;
