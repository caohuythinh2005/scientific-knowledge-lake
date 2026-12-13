-- partition-by: publication_year
-- Institution collaboration edges with display names, so serving never reads Silver.
SELECT e.publication_year, e.institution_id_a, e.institution_id_b,
       a.display_name AS institution_a, b.display_name AS institution_b,
       a.country_code AS country_code_a, b.country_code AS country_code_b,
       e.collaboration_count
FROM institution_collaboration AS e
JOIN silver_institutions AS a ON a.institution_id = e.institution_id_a
JOIN silver_institutions AS b ON b.institution_id = e.institution_id_b
