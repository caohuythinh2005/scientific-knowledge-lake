-- partition-by: publication_year
SELECT publication_year, institution_id, country_code, display_name,
       count(*) AS publication_count, sum(cited_by_count) AS citation_count
FROM work_institutions
GROUP BY publication_year, institution_id, country_code, display_name
