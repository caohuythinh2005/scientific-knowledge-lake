SELECT a.publication_year, a.country_code AS country_code_a,
       b.country_code AS country_code_b, count(*) AS collaboration_count
FROM work_countries AS a
JOIN work_countries AS b ON a.work_id = b.work_id AND a.country_code < b.country_code
GROUP BY a.publication_year, a.country_code, b.country_code
