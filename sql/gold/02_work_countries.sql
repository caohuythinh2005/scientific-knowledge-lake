-- view
SELECT DISTINCT work_id, publication_year, country_code, cited_by_count
FROM work_institutions
WHERE country_code IS NOT NULL
