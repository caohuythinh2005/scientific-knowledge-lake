-- partition-by: publication_year
SELECT w.publication_year, w.primary_source_id, s.display_name, s.issn_l, w.oa_status,
       count(*) AS publication_count, count(w.is_oa) AS known_oa_count,
       count(CASE WHEN w.is_oa THEN 1 END) AS oa_count
FROM silver_works AS w
LEFT JOIN silver_sources AS s ON w.primary_source_id = s.source_id
WHERE w.publication_year IS NOT NULL
GROUP BY w.publication_year, w.primary_source_id, s.display_name, s.issn_l, w.oa_status
