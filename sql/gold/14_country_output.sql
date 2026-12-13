SELECT publication_year, country_code,
       count(*) AS publication_count, sum(cited_by_count) AS citation_count
FROM work_countries
GROUP BY publication_year, country_code
