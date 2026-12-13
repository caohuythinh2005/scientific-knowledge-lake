WITH bands AS (
    SELECT publication_year,
           CASE
               WHEN cited_by_count IS NULL OR cited_by_count < 0 THEN -1
               WHEN cited_by_count = 0 THEN 0
               WHEN cited_by_count < 10 THEN 1
               WHEN cited_by_count < 50 THEN 2
               WHEN cited_by_count < 100 THEN 3
               ELSE 4
           END AS citation_band
    FROM silver_works
    WHERE publication_year IS NOT NULL
)
SELECT publication_year, citation_band, count(*) AS publication_count
FROM bands
GROUP BY publication_year, citation_band
