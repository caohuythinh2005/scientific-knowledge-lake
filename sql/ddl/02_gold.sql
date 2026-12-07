CREATE NAMESPACE IF NOT EXISTS {catalog}.{namespace};

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.publications_by_topic (
    publication_year int, topic_id string, display_name string, domain string,
    publication_count bigint, citation_count bigint
) USING iceberg PARTITIONED BY (publication_year);

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.topic_growth (
    publication_year int, topic_id string, display_name string, domain string,
    publication_count bigint, citation_count bigint, previous_count bigint, previous_year int,
    growth_rate double, is_emerging boolean
) USING iceberg PARTITIONED BY (publication_year);

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.citation_distribution (
    publication_year int, citation_band int, publication_count bigint
) USING iceberg;

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.institution_output (
    publication_year int, institution_id string, country_code string, display_name string,
    publication_count bigint, citation_count bigint
) USING iceberg PARTITIONED BY (publication_year);

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.country_output (
    publication_year int, country_code string, publication_count bigint, citation_count bigint
) USING iceberg;

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.institution_collaboration (
    publication_year int, institution_id_a string, institution_id_b string,
    collaboration_count bigint
) USING iceberg PARTITIONED BY (publication_year);

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.country_collaboration (
    publication_year int, country_code_a string, country_code_b string, collaboration_count bigint
) USING iceberg;

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.source_oa_trends (
    publication_year int, primary_source_id string, display_name string, issn_l string,
    oa_status string, publication_count bigint, known_oa_count bigint, oa_count bigint
) USING iceberg PARTITIONED BY (publication_year);

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.topic_citation_edges (
    citing_year int, citing_topic_id string, cited_topic_id string, edge_count bigint
) USING iceberg PARTITIONED BY (citing_year);

CREATE TABLE IF NOT EXISTS {catalog}.{namespace}.citation_network (
    cited_work_id string, incoming_cohort_citations bigint, cited_topic_id string
) USING iceberg;
