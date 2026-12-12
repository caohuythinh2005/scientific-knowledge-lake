SELECT institution_id, display_name, country_code, publication_count, citation_count
FROM iceberg.serving.institution_output
WHERE publication_year = 2023
ORDER BY publication_count DESC, institution_id
LIMIT 30;

SELECT country_code, publication_count, citation_count
FROM iceberg.serving.country_output
WHERE publication_year = 2023
ORDER BY publication_count DESC, country_code;

SELECT country_code_a, country_code_b, collaboration_count
FROM iceberg.serving.country_collaboration
WHERE publication_year = 2023
ORDER BY collaboration_count DESC, country_code_a, country_code_b
LIMIT 30;

SELECT institution_a, institution_b, collaboration_count
FROM iceberg.serving.institution_pairs
WHERE publication_year = 2023
ORDER BY collaboration_count DESC, institution_id_a, institution_id_b
LIMIT 30;
