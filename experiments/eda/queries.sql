-- Silver EDA queries (Trino, catalog iceberg, schema silver_05gb | silver_20gb | silver_39gb).
-- Run on December 14, 2026; results in results/<schema>.<name>.tsv. On 20 and 39 GB, Trino's
-- 1 GB per-node limit forced approx_distinct for distinct counts and a 1/16 hash sample
-- (substr(to_hex(xxhash64(to_utf8(key))), 1, 1) = '0') for the per-work and per-author queries.

-- snap
SELECT t, snapshot_id, committed_at, dsid FROM (SELECT 'works' t, snapshot_id, committed_at, summary['skl.dataset-id'] dsid FROM "works$snapshots" UNION ALL SELECT 'work_authorships', snapshot_id, committed_at, summary['skl.dataset-id'] FROM "work_authorships$snapshots" UNION ALL SELECT 'work_citations', snapshot_id, committed_at, summary['skl.dataset-id'] FROM "work_citations$snapshots" UNION ALL SELECT 'authors', snapshot_id, committed_at, summary['skl.dataset-id'] FROM "authors$snapshots") ORDER BY t, committed_at;

-- counts
SELECT (SELECT count(*) FROM works) works, (SELECT count(*) FROM authors) authors, (SELECT count(*) FROM institutions) institutions, (SELECT count(*) FROM topics) topics, (SELECT count(*) FROM sources) sources, (SELECT count(*) FROM work_authorships) authorships, (SELECT count(*) FROM work_topics) work_topics, (SELECT count(*) FROM work_citations) citations;

-- works
SELECT count(*) n, count(DISTINCT work_id) ids, min(publication_year) ymin, max(publication_year) ymax, count_if(publication_year IS NULL) y_null, count_if(publication_year BETWEEN 2000 AND 2025) y2000_2025, count_if(doi IS NULL) doi_null, count_if(is_oa) oa, count_if(is_oa IS NULL) oa_null, avg(cited_by_count) cit_avg, approx_percentile(cited_by_count, 0.5) cit_p50, approx_percentile(cited_by_count, 0.9) cit_p90, approx_percentile(cited_by_count, 0.99) cit_p99, max(cited_by_count) cit_max, count_if(cited_by_count = 0) cit_zero, count_if(primary_source_id IS NULL) src_null, count_if(primary_topic_id IS NULL) topic_null FROM works;

-- years
SELECT publication_year, count(*) n FROM works GROUP BY 1 ORDER BY 1;

-- types
SELECT type, count(*) n FROM works GROUP BY 1 ORDER BY 2 DESC LIMIT 10;

-- oa
SELECT oa_status, count(*) n FROM works GROUP BY 1 ORDER BY 2 DESC;

-- auth
SELECT count(*) n, count(DISTINCT work_id) works, count(DISTINCT author_id) authors, count(DISTINCT institution_id) insts, count_if(institution_id IS NULL) inst_null, count_if(is_corresponding) corresp FROM work_authorships;

-- authperwork
SELECT avg(n) avg_n, approx_percentile(n, 0.5) p50, approx_percentile(n, 0.9) p90, approx_percentile(n, 0.99) p99, max(n) mx, count_if(n = 1) single FROM (SELECT work_id, count(DISTINCT author_id) n FROM work_authorships GROUP BY 1);

-- worksperauthor
SELECT avg(n) avg_n, approx_percentile(n, 0.5) p50, approx_percentile(n, 0.99) p99, max(n) mx, count_if(n = 1) single FROM (SELECT author_id, count(DISTINCT work_id) n FROM work_authorships GROUP BY 1);

-- orphans
SELECT (SELECT count(DISTINCT a.author_id) FROM work_authorships a LEFT JOIN authors b ON a.author_id = b.author_id WHERE b.author_id IS NULL) auth_missing, (SELECT count(DISTINCT a.institution_id) FROM work_authorships a LEFT JOIN institutions b ON a.institution_id = b.institution_id WHERE a.institution_id IS NOT NULL AND b.institution_id IS NULL) inst_missing, (SELECT count(*) FROM work_authorships a LEFT JOIN works w ON a.work_id = w.work_id WHERE w.work_id IS NULL) auth_rows_no_work;

-- dims
SELECT 'authors' t, count(*) n, count_if(has_full_profile) full_profile FROM authors UNION ALL SELECT 'institutions', count(*), count_if(has_full_profile) FROM institutions UNION ALL SELECT 'topics', count(*), count_if(has_full_profile) FROM topics UNION ALL SELECT 'sources', count(*), count_if(has_full_profile) FROM sources;

-- geo
SELECT count(DISTINCT country_code) countries, count_if(country_code IS NULL) cc_null FROM institutions;

-- insttypes
SELECT type, count(*) n FROM institutions GROUP BY 1 ORDER BY 2 DESC LIMIT 8;

-- topics
SELECT count(DISTINCT domain) domains, count(DISTINCT field) fields, count(DISTINCT subfield) subfields FROM topics;

-- topicperwork
SELECT avg(n) avg_n, max(n) mx FROM (SELECT work_id, count(*) n FROM work_topics GROUP BY 1);

-- cites
SELECT count(*) n, count(DISTINCT citing_work_id) citing, count(DISTINCT cited_work_id) cited FROM work_citations;

-- citesin
SELECT count(*) internal_edges FROM work_citations c JOIN works w ON c.cited_work_id = w.work_id;
