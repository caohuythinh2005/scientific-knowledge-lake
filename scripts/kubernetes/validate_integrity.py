"""Validate Silver/Gold referential integrity and Gold reconciliation through Trino.

Every check is one SQL statement returning a single number. A ``zero`` check passes when the
number is 0 (it counts violations); a ``positive`` check passes when the number is above 0
(the table is not empty). Run it against a port-forwarded Trino after the Gold job succeeds:

    kubectl -n skl-platform port-forward svc/trino 18080:8080 &
    python scripts/kubernetes/validate_integrity.py --silver silver_05gb --gold gold_05gb \
        --output output/validation/05gb.json
"""

import argparse
import json
import re
import sys
from pathlib import Path
from time import perf_counter
from typing import Any, NamedTuple

SILVER_TABLES = (
    "works",
    "authors",
    "institutions",
    "topics",
    "sources",
    "work_authorships",
    "work_topics",
    "work_citations",
)
GOLD_TABLES = (
    "publications_by_topic",
    "topic_growth",
    "citation_distribution",
    "institution_output",
    "country_output",
    "institution_collaboration",
    "country_collaboration",
    "source_oa_trends",
    "topic_citation_edges",
    "citation_network",
)
# Natural keys of the five entity tables.
ENTITY_KEYS = {
    "works": "work_id",
    "authors": "author_id",
    "institutions": "institution_id",
    "topics": "topic_id",
    "sources": "source_id",
}
# (child table, child column, parent table, parent column): every non-null child value must exist.
FOREIGN_KEYS = (
    ("work_authorships", "work_id", "works", "work_id"),
    ("work_authorships", "author_id", "authors", "author_id"),
    ("work_authorships", "institution_id", "institutions", "institution_id"),
    ("work_topics", "work_id", "works", "work_id"),
    ("work_topics", "topic_id", "topics", "topic_id"),
    ("works", "primary_topic_id", "topics", "topic_id"),
    ("works", "primary_source_id", "sources", "source_id"),
    ("work_citations", "citing_work_id", "works", "work_id"),
    ("work_citations", "cited_work_id", "works", "work_id"),
)
_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")


class Check(NamedTuple):
    """One named validation: the SQL and how its single numeric result is judged."""

    name: str
    sql: str
    kind: str  # "zero" (violations must be 0) or "positive" (must be above 0)


def _identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid SQL identifier: {value}")
    return value


def build_checks(catalog: str, silver: str, gold: str) -> list[Check]:
    """Return the full ordered list of Silver and Gold checks for the given namespaces."""
    s = f"{_identifier(catalog)}.{_identifier(silver)}"
    g = f"{catalog}.{_identifier(gold)}"
    checks = [
        Check(f"silver.{table}.not_empty", f"SELECT count(*) FROM {s}.{table}", "positive")
        for table in SILVER_TABLES
    ]
    checks += [
        Check(
            f"silver.{table}.unique_{key}",
            f"SELECT count(*) - count(DISTINCT {key}) FROM {s}.{table}",
            "zero",
        )
        for table, key in ENTITY_KEYS.items()
    ]
    checks += [
        Check(
            f"silver.fk.{child}.{column}->{parent}",
            f"SELECT count(*) FROM {s}.{child} c LEFT JOIN {s}.{parent} p "
            f"ON c.{column} = p.{parent_column} "
            f"WHERE c.{column} IS NOT NULL AND p.{parent_column} IS NULL",
            "zero",
        )
        for child, column, parent, parent_column in FOREIGN_KEYS
    ]
    checks += [
        Check(
            "silver.work_citations.no_self_citation",
            f"SELECT count(*) FROM {s}.work_citations WHERE citing_work_id = cited_work_id",
            "zero",
        ),
        Check(
            "silver.work_citations.no_duplicate_edges",
            f"SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT citing_work_id, "
            f"cited_work_id FROM {s}.work_citations)) FROM {s}.work_citations",
            "zero",
        ),
        Check(
            "silver.work_topics.at_most_one_primary_per_work",
            f"SELECT count(*) FROM (SELECT work_id FROM {s}.work_topics WHERE is_primary "
            "GROUP BY work_id HAVING count(*) > 1)",
            "zero",
        ),
    ]
    checks += [
        Check(f"gold.{table}.not_empty", f"SELECT count(*) FROM {g}.{table}", "positive")
        for table in GOLD_TABLES
    ]
    checks += [
        Check(
            "gold.citation_distribution.sum_equals_dated_works",
            f"SELECT abs((SELECT sum(publication_count) FROM {g}.citation_distribution) - "
            f"(SELECT count(*) FROM {s}.works WHERE publication_year IS NOT NULL))",
            "zero",
        ),
        Check(
            "gold.publications_by_topic.sum_equals_primary_topic_works",
            f"SELECT abs((SELECT sum(publication_count) FROM {g}.publications_by_topic) - "
            f"(SELECT count(*) FROM {s}.works w JOIN {s}.work_topics wt "
            "ON w.work_id = wt.work_id AND wt.is_primary "
            f"JOIN {s}.topics t ON wt.topic_id = t.topic_id WHERE w.publication_year IS NOT NULL))",
            "zero",
        ),
        Check(
            "gold.citation_distribution.bands_in_range",
            f"SELECT count(*) FROM {g}.citation_distribution "
            "WHERE citation_band NOT BETWEEN -1 AND 4",
            "zero",
        ),
        Check(
            "gold.topic_growth.rate_null_without_adjacent_year",
            f"SELECT count(*) FROM {g}.topic_growth "
            "WHERE growth_rate IS NOT NULL AND previous_year <> publication_year - 1",
            "zero",
        ),
        Check(
            "gold.topic_growth.emerging_meets_threshold",
            f"SELECT count(*) FROM {g}.topic_growth "
            "WHERE is_emerging AND NOT (growth_rate >= 0.25 AND previous_count >= 20)",
            "zero",
        ),
        Check(
            "gold.institution_collaboration.pairs_ordered",
            f"SELECT count(*) FROM {g}.institution_collaboration "
            "WHERE institution_id_a >= institution_id_b",
            "zero",
        ),
        Check(
            "gold.country_collaboration.pairs_ordered",
            f"SELECT count(*) FROM {g}.country_collaboration "
            "WHERE country_code_a >= country_code_b",
            "zero",
        ),
        Check(
            "gold.topic_citation_edges.not_above_silver_edges",
            f"SELECT greatest(0, (SELECT sum(edge_count) FROM {g}.topic_citation_edges) - "
            f"(SELECT count(*) FROM {s}.work_citations))",
            "zero",
        ),
    ]
    return checks


def judge(check: Check, value: float) -> bool:
    """Decide whether the single numeric result satisfies the check."""
    return value == 0 if check.kind == "zero" else value > 0


def run_checks(cursor: Any, checks: list[Check]) -> list[dict[str, Any]]:
    """Execute each check; a failing query is recorded as an error and does not stop the run."""
    results = []
    for check in checks:
        start = perf_counter()
        try:
            cursor.execute(check.sql)
            row = cursor.fetchone()
            value = float(row[0]) if row and row[0] is not None else 0.0
            status = "pass" if judge(check, value) else "fail"
            detail: dict[str, Any] = {"value": value}
        except Exception as error:  # noqa: BLE001 - report every query failure, keep going
            status, detail = "error", {"error": str(error)[:300]}
        results.append(
            {
                "name": check.name,
                "kind": check.kind,
                "status": status,
                "seconds": round(perf_counter() - start, 2),
                **detail,
            }
        )
    return results


def main() -> None:
    """Run all checks against Trino, print a summary, and exit non-zero on any failure."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--catalog", default="iceberg")
    parser.add_argument("--silver", default="silver")
    parser.add_argument("--gold", default="gold")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    from trino.dbapi import connect

    checks = build_checks(args.catalog, args.silver, args.gold)
    with (
        connect(
            host=args.host,
            port=args.port,
            user="skl_analyst",
            catalog=args.catalog,
            request_timeout=600,
        ) as connection,
        connection.cursor() as cursor,
    ):
        results = run_checks(cursor, checks)
    summary = {
        status: sum(r["status"] == status for r in results) for status in ("pass", "fail", "error")
    }
    report = {"silver": args.silver, "gold": args.gold, "summary": summary, "checks": results}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    for result in results:
        value = result.get("value", result.get("error"))
        print(f"{result['status'].upper():5} {result['name']}  ({value})")
    print(f"\n{summary['pass']} passed, {summary['fail']} failed, {summary['error']} errors")
    sys.exit(0 if summary["fail"] == 0 and summary["error"] == 0 else 1)


if __name__ == "__main__":
    main()
