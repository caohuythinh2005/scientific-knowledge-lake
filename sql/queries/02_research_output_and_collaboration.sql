SELECT institution_id, display_name, country_code, publication_count, citation_count
FROM iceberg.gold.institution_output
WHERE publication_year = 2023
ORDER BY publication_count DESC, institution_id
LIMIT 30;

SELECT country_code, publication_count, citation_count
FROM iceberg.gold.country_output
WHERE publication_year = 2023
ORDER BY publication_count DESC, country_code;

SELECT country_code_a, country_code_b, collaboration_count
FROM iceberg.gold.country_collaboration
WHERE publication_year = 2023
ORDER BY collaboration_count DESC, country_code_a, country_code_b
LIMIT 30;

SELECT a.display_name AS institution_a, b.display_name AS institution_b, e.collaboration_count
FROM iceberg.gold.institution_collaboration AS e
JOIN iceberg.silver.institutions AS a ON e.institution_id_a = a.institution_id
JOIN iceberg.silver.institutions AS b ON e.institution_id_b = b.institution_id
WHERE e.publication_year = 2023
ORDER BY e.collaboration_count DESC, e.institution_id_a, e.institution_id_b
LIMIT 30;
