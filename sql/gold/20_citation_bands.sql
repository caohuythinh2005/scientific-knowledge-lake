-- Dashboard-ready citation histogram: readable band labels with a sort key.
SELECT publication_year, citation_band AS band_order,
       CASE citation_band
           WHEN -1 THEN 'Unknown'
           WHEN 0 THEN '0'
           WHEN 1 THEN '1–9'
           WHEN 2 THEN '10–49'
           WHEN 3 THEN '50–99'
           ELSE '100+'
       END AS citation_band,
       publication_count
FROM citation_distribution
