"""Validate the deployed synthetic cohort through Trino and Superset."""

import argparse
import json
from pathlib import Path
from typing import Any
from urllib.request import Request, urlopen

TRINO = "http://127.0.0.1:18080"
SUPERSET = "http://127.0.0.1:18088"


def query(sql: str) -> list[list[Any]]:
    """Execute SQL through the Trino statement protocol and follow all result pages."""
    request = Request(f"{TRINO}/v1/statement", sql.encode(), {"X-Trino-User": "skl_analyst"})
    rows = []
    for _ in range(1000):
        with urlopen(request, timeout=45) as response:
            result = json.load(response)
        if "error" in result:
            raise RuntimeError(
                f"Trino rejected the verification query: {result['error']['message']}"
            )
        rows.extend(result.get("data", []))
        next_uri = result.get("nextUri")
        if not next_uri:
            return rows
        request = Request(next_uri, headers={"X-Trino-User": "skl_analyst"})
    raise RuntimeError("Trino verification exceeded the page budget")


def verify_dashboard(credentials: Path) -> dict[str, Any]:
    """Authenticate to Superset and check the published dashboard and its charts."""
    config = dict(line.split("=", 1) for line in credentials.read_text().splitlines())
    login = Request(
        f"{SUPERSET}/api/v1/security/login",
        json.dumps(
            {
                "username": config["SUPERSET_ADMIN_USERNAME"],
                "password": config["SUPERSET_ADMIN_PASSWORD"],
                "provider": "db",
                "refresh": False,
            }
        ).encode(),
        {"Content-Type": "application/json"},
    )
    with urlopen(login, timeout=20) as response:
        token = json.load(response)["access_token"]
    headers = {"Authorization": f"Bearer {token}"}
    dashboard_request = Request(
        f"{SUPERSET}/api/v1/dashboard/scientific-knowledge-lake",
        headers=headers,
    )
    with urlopen(dashboard_request, timeout=20) as response:
        dashboard = json.load(response)["result"]
    dashboard_id = dashboard["id"]
    charts_request = Request(f"{SUPERSET}/api/v1/dashboard/{dashboard_id}/charts", headers=headers)
    with urlopen(charts_request, timeout=20) as response:
        charts = json.load(response)["result"]
    if not dashboard["published"] or len(charts) != 10:
        raise RuntimeError("The Superset dashboard did not publish all 10 charts")
    return {
        "dashboard_id": dashboard_id,
        "dashboard_charts": len(charts),
        "dashboard_url": f"{SUPERSET}/superset/dashboard/scientific-knowledge-lake/",
    }


def main() -> None:
    """Check both schemas, a real collaboration aggregate, and dashboard health."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-works", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--gold-tables", nargs="+", required=True)
    args = parser.parse_args()
    silver = [row[0] for row in query("SHOW TABLES FROM iceberg.silver")]
    gold = [row[0] for row in query("SHOW TABLES FROM iceberg.gold")]
    serving = query("SELECT gold_namespace FROM iceberg.serving.serving_cohort")[0][0]
    served_works = query("SELECT sum(publication_count) FROM iceberg.serving.citation_bands")[0][0]
    years = query("""
        SELECT publication_year, sum(publication_count)
        FROM iceberg.gold.citation_distribution
        GROUP BY publication_year
        ORDER BY publication_year
    """)
    work_count = query("SELECT count(*) FROM iceberg.silver.works")[0][0]
    collaboration = query(
        "SELECT coalesce(sum(collaboration_count), 0) FROM iceberg.gold.country_collaboration"
    )[0][0]
    citation_edges = query("SELECT count(*) FROM iceberg.silver.work_citations")[0][0]
    if (
        len(silver) != 8
        or len(gold) != len(args.gold_tables)
        or set(gold) != set(args.gold_tables)
        or serving != "gold"
        or served_works != work_count
        or work_count != args.expected_works
        or sum(row[1] for row in years) != work_count
        or collaboration <= 0
        or citation_edges <= 0
    ):
        raise RuntimeError("The served dataset differs from the synthetic cohort contract")
    with urlopen(f"{SUPERSET}/health", timeout=10) as response:
        if response.read().strip() != b"OK":
            raise RuntimeError("Superset failed its health endpoint")
    evidence = {
        "silver_tables": silver,
        "gold_tables": gold,
        "serving_namespace": serving,
        "works": work_count,
        "publication_count_by_year": years,
        "cross_country_pair_occurrences": collaboration,
        "citation_edges": citation_edges,
        **verify_dashboard(args.credentials),
        "trino_url": TRINO,
    }
    args.output.write_text(json.dumps(evidence, indent=2) + "\n")
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
