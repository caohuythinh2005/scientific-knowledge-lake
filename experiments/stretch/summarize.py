"""Summarize OpenAlex stretch runs copied by scripts/kubernetes/run-stretch.sh.

Reads experiments/stretch/results/openalex/<cohort>/<run>.json and writes one Markdown table per
suite to experiments/stretch/results/openalex-summary.md. Only the standard library is used.
"""

import argparse
import json
from collections.abc import Callable, Iterable
from pathlib import Path
from statistics import median
from typing import Any

ROOT = Path(__file__).resolve().parent / "results"
Record = dict[str, Any]


def load(root: Path) -> list[Record]:
    """Load every run record, ordered by input size, suite and run ID."""
    records = [json.loads(path.read_text()) for path in sorted(root.glob("*/*.json"))]
    return sorted(
        records,
        key=lambda r: (r["metadata"].get("compressed_bytes", 0), r["suite"], r["run_id"]),
    )


def gb(value: float | None) -> str:
    return "—" if value is None else f"{value / 1e9:.2f}"


def mb(value: float | None) -> str:
    return "—" if value is None else f"{value / 1e6:.2f}"


def seconds(value: float | None) -> str:
    return "—" if value is None else f"{value:.2f}"


def med(values: Iterable[float | None]) -> float | None:
    present = [value for value in values if value is not None]
    return median(present) if present else None


def scan_stat(measurement: Record, name: str) -> float | None:
    """Read a Trino statistic from either the raw client stats or a flattened record."""
    stats = measurement.get("stats") or {}
    flat = {"physicalInputBytes": "physical_input_bytes", "processedRows": "processed_rows"}
    value = stats.get(name, measurement.get(flat.get(name, name)))
    return None if value is None else float(value)


def table(headers: list[str], rows: list[list[str]]) -> list[str]:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(" --- " for _ in headers) + "|"]
    return lines + ["| " + " | ".join(row) + " |" for row in rows]


def pagerank_rows(records: list[Record]) -> list[list[str]]:
    return [
        [
            r["cohort"],
            r["suite"],
            gb(r["metadata"].get("compressed_bytes")),
            r["result"].get("graph", f"top_{r['metadata'].get('max_vertices')}_cited"),
            f"{r['result']['vertices']:,}",
            f"{r['result']['edges']:,}",
            str(r["result"]["iterations"]),
            f"{r['result']['last_l1_change']:.2e}" if "last_l1_change" in r["result"] else "—",
            seconds(r["result"].get("total_runtime_seconds")),
            f"`{r['run_id']}`",
        ]
        for r in records
    ]


def approximate_rows(records: list[Record]) -> list[list[str]]:
    rows = []
    for r in records:
        result = r["result"]
        exact = med(m["runtime_seconds"] for m in result["measurements"]["exact"])
        hll = med(m["runtime_seconds"] for m in result["measurements"]["hll"])
        rows.append(
            [
                r["cohort"],
                str(r["metadata"]["year"]),
                str(r["metadata"]["rsd"]),
                f"{result['measurements']['exact'][0]['authors']:,}",
                f"{result['measurements']['hll'][0]['authors']:,}",
                f"{result['relative_error']:.4%}" if result["relative_error"] is not None else "—",
                seconds(exact),
                seconds(hll),
                f"{exact / hll:.2f}×" if exact and hll else "—",
                f"`{r['run_id']}`",
            ]
        )
    return rows


def skipping_rows(records: list[Record]) -> list[list[str]]:
    rows = []
    for r in records:
        result = r["result"]
        off, on = result["measurements"]["bloom_off"], result["measurements"]["bloom_on"]
        rows.append(
            [
                r["cohort"],
                f"{result['layout']['files']:,}",
                mb(result["layout"]["bytes"]),
                mb(med(scan_stat(m, "physicalInputBytes") for m in off)),
                mb(med(scan_stat(m, "physicalInputBytes") for m in on)),
                f"{med(scan_stat(m, 'processedRows') for m in off) or 0:,.0f}",
                f"{med(scan_stat(m, 'processedRows') for m in on) or 0:,.0f}",
                seconds(med(m["runtime_seconds"] for m in off)),
                seconds(med(m["runtime_seconds"] for m in on)),
                f"`{r['run_id']}`",
            ]
        )
    return rows


def evolution_rows(records: list[Record]) -> list[list[str]]:
    rows = []
    for r in records:
        result = r["result"]
        for spec in result["files_after"]:
            rows.append(
                [
                    r["cohort"],
                    str(spec["spec_id"]),
                    "year" if spec["spec_id"] == 0 else "year + bucket(32, work_id)",
                    f"{spec['rows']:,}",
                    f"{spec['files']:,}",
                    mb(spec["bytes"]),
                    f"{spec['files_in_filter_year']:,}",
                    mb(spec["bytes_in_filter_year"]),
                    "yes" if result.get("original_files_retained") else "no",
                    f"`{r['run_id']}`",
                ]
            )
    return rows


Rows = Callable[[list[Record]], list[list[str]]]
SECTIONS: list[tuple[str, tuple[str, ...], list[str], Rows]] = [
    (
        "Bounded citation PageRank",
        ("pagerank", "graphframes-pagerank"),
        [
            "Cohort",
            "Suite",
            "Input (GB)",
            "Graph",
            "Vertices",
            "Edges",
            "Iterations",
            "Last L1 change",
            "Runtime (s)",
            "Run",
        ],
        pagerank_rows,
    ),
    (
        "Exact vs HyperLogLog++ distinct authors",
        ("approximate",),
        [
            "Cohort",
            "Year",
            "RSD",
            "Exact",
            "HLL++",
            "Relative error",
            "Exact median (s)",
            "HLL median (s)",
            "Speed-up",
            "Run",
        ],
        approximate_rows,
    ),
    (
        "Parquet Bloom filter data skipping (Trino point lookup on work_id)",
        ("data-skipping",),
        [
            "Cohort",
            "Files",
            "Table (MB)",
            "Read off (MB)",
            "Read on (MB)",
            "Rows off",
            "Rows on",
            "Off median (s)",
            "On median (s)",
            "Run",
        ],
        skipping_rows,
    ),
    (
        "Iceberg partition evolution (file inventory after evolving in place)",
        ("partition-evolution",),
        [
            "Cohort",
            "Spec",
            "Partitioning",
            "Rows",
            "Files",
            "MB",
            "Files in filter year",
            "MB in filter year",
            "Original files kept",
            "Run",
        ],
        evolution_rows,
    ),
]


def render(records: list[Record]) -> str:
    lines = [
        "# OpenAlex stretch results",
        "",
        "Generated by `python3 experiments/stretch/summarize.py` from the run records in",
        "`results/openalex/`. Medians are over the measured repetitions; see each record for",
        "pinned Silver snapshot IDs, parameters and every measurement.",
    ]
    for title, suites, headers, rows in SECTIONS:
        selected = [r for r in records if r["suite"] in suites]
        lines += ["", f"## {title}", ""]
        lines += table(headers, rows(selected)) if selected else ["No runs yet."]
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "openalex")
    parser.add_argument("--output", type=Path, default=ROOT / "openalex-summary.md")
    args = parser.parse_args()
    records = load(args.input)
    args.output.write_text(render(records), encoding="utf-8")
    print(f"Wrote {args.output} from {len(records)} runs")


if __name__ == "__main__":
    main()
