CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace};

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.works (
    work_id string, doi string, display_name string, type string, publication_year int,
    cited_by_count bigint, is_oa boolean, oa_status string, primary_source_id string,
    primary_topic_id string
) USING iceberg PARTITIONED BY (publication_year);

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.authors (
    author_id string, display_name string, orcid string, works_count bigint,
    cited_by_count bigint, has_full_profile boolean
) USING iceberg;

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.institutions (
    institution_id string, display_name string, country_code string, type string,
    ror string, has_full_profile boolean
) USING iceberg;

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.topics (
    topic_id string, display_name string, subfield string, field string,
    domain string, has_full_profile boolean
) USING iceberg;

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.sources (
    source_id string, display_name string, issn_l string, is_oa boolean, type string,
    has_full_profile boolean
) USING iceberg;

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.work_authorships (
    work_id string, author_id string, institution_id string, author_position string,
    is_corresponding boolean
) USING iceberg PARTITIONED BY (bucket(32, work_id));

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.work_topics (
    work_id string, topic_id string, score double, is_primary boolean
) USING iceberg PARTITIONED BY (bucket(32, work_id));

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.work_citations (
    citing_work_id string, cited_work_id string, citing_year int
) USING iceberg PARTITIONED BY (citing_year);
