"""Check the OpenAlex stretch summary built from copied run records."""

import importlib.util
import json
from pathlib import Path
from types import ModuleType

REPO_ROOT = Path(__file__).resolve().parents[2]


def _summary() -> ModuleType:
    path = REPO_ROOT / "experiments" / "stretch" / "summarize.py"
    spec = importlib.util.spec_from_file_location("stretch_summary", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _write(root: Path, cohort: str, run: str, suite: str, size: int, result: dict) -> None:
    record = {
        "cohort": cohort,
        "run_id": run,
        "suite": suite,
        "metadata": {"suite": suite, "compressed_bytes": size, "year": 2023, "rsd": 0.05},
        "result": result,
    }
    (root / cohort).mkdir(parents=True, exist_ok=True)
    (root / cohort / f"{run}.json").write_text(json.dumps(record), encoding="utf-8")


def test_summary_renders_each_suite_in_size_order(tmp_path: Path) -> None:
    summary = _summary()
    probe = {"runtime_seconds": 1.0, "stats": {"physicalInputBytes": 4e6, "processedRows": 10}}
    _write(
        tmp_path,
        "39gb",
        "big-hll",
        "approximate",
        39,
        {
            "relative_error": 0.01,
            "measurements": {
                "exact": [{"authors": 100, "runtime_seconds": 4.0}],
                "hll": [{"authors": 101, "runtime_seconds": 2.0}],
            },
        },
    )
    _write(
        tmp_path,
        "05gb",
        "small-hll",
        "approximate",
        5,
        {
            "relative_error": None,
            "measurements": {
                "exact": [{"authors": 0, "runtime_seconds": 1.0}],
                "hll": [{"authors": 0, "runtime_seconds": 1.0}],
            },
        },
    )
    _write(
        tmp_path,
        "05gb",
        "small-bloom",
        "data-skipping",
        5,
        {
            "layout": {"files": 16, "bytes": 8e6},
            "measurements": {"bloom_off": [probe], "bloom_on": [{**probe, "runtime_seconds": 0.5}]},
        },
    )
    _write(
        tmp_path,
        "05gb",
        "small-pr",
        "pagerank",
        5,
        {
            "vertices": 10,
            "edges": 7,
            "iterations": 10,
            "last_l1_change": 1e-4,
            "total_runtime_seconds": 3.0,
        },
    )

    text = summary.render(summary.load(tmp_path))

    hll = text.split("## Exact vs HyperLogLog++")[1].split("##")[0]
    assert hll.index("small-hll") < hll.index("big-hll")
    assert "2.00×" in hll and "1.0000%" in hll
    assert "| 05gb | 16 | 8.00 | 4.00 | 4.00 | 10 | 10 | 1.00 | 0.50 |" in text
    assert "1.00e-04" in text
    assert "## Iceberg partition evolution" in text and "No runs yet." in text
