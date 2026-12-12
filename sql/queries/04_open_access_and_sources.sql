SELECT publication_year, sum(publication_count) AS publications, sum(oa_count) AS open_access,
    CAST(sum(oa_count) AS double) / nullif(sum(known_oa_count), 0) AS open_access_share
FROM iceberg.serving.source_oa_trends
GROUP BY publication_year
ORDER BY publication_year;

SELECT primary_source_id, display_name, sum(publication_count) AS publications,
    CAST(sum(oa_count) AS double) / nullif(sum(known_oa_count), 0) AS open_access_share
FROM iceberg.serving.source_oa_trends
WHERE publication_year = 2023 AND primary_source_id IS NOT NULL
GROUP BY primary_source_id, display_name
ORDER BY publications DESC, primary_source_id
LIMIT 30;
