-- partition-by: publication_year
SELECT a.publication_year, a.institution_id AS institution_id_a,
       b.institution_id AS institution_id_b, count(*) AS collaboration_count
FROM work_institutions AS a
JOIN work_institutions AS b ON a.work_id = b.work_id AND a.institution_id < b.institution_id
GROUP BY a.publication_year, a.institution_id, b.institution_id
