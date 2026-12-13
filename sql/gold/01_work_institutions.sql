-- view
WITH links AS (
    SELECT DISTINCT work_id, institution_id
    FROM silver_work_authorships
    WHERE institution_id IS NOT NULL
)
SELECT w.work_id, w.publication_year, w.cited_by_count, i.institution_id,
       i.country_code, i.display_name
FROM links AS l
JOIN silver_works AS w ON w.work_id = l.work_id
JOIN silver_institutions AS i ON i.institution_id = l.institution_id
WHERE w.publication_year IS NOT NULL
