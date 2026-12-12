"""Unit tests for the Silver/Gold integrity validator (Part 2)."""

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest


def _load() -> ModuleType:
    script = (
        Path(__file__).resolve().parents[2] / "scripts" / "kubernetes" / "validate_integrity.py"
    )
    spec = importlib.util.spec_from_file_location("skl_validate_integrity", script)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


validator = _load()


class FakeCursor:
    """Return scripted values per statement; raise for statements containing a marker."""

    def __init__(self, value: Any = 0, fail_on: str | None = None) -> None:
        self.value = value
        self.fail_on = fail_on
        self.sql = ""

    def execute(self, sql: str) -> None:
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("table not found")
        self.sql = sql

    def fetchone(self) -> list[Any]:
        return [self.value]


def test_checks_cover_every_table_and_use_requested_namespaces() -> None:
    checks = validator.build_checks("iceberg", "silver_05gb", "gold_05gb")
    names = [check.name for check in checks]
    assert len(names) == len(set(names))
    for table in validator.SILVER_TABLES:
        assert f"silver.{table}.not_empty" in names
    for table in validator.GOLD_TABLES:
        assert f"gold.{table}.not_empty" in names
    assert sum(name.startswith("silver.fk.") for name in names) == len(validator.FOREIGN_KEYS)
    assert all("silver_05gb" in c.sql or "gold_05gb" in c.sql for c in checks)
    assert all("iceberg.silver." not in c.sql and "iceberg.gold." not in c.sql for c in checks)


@pytest.mark.parametrize("bad", ["Silver", "silver;drop", "1silver", "a-b", ""])
def test_namespace_identifiers_are_validated(bad: str) -> None:
    with pytest.raises(ValueError):
        validator.build_checks("iceberg", bad, "gold")
    with pytest.raises(ValueError):
        validator.build_checks("iceberg", "silver", bad)


def test_zero_and_positive_checks_are_judged_correctly() -> None:
    zero = validator.Check("z", "SELECT 0", "zero")
    positive = validator.Check("p", "SELECT 1", "positive")
    assert validator.judge(zero, 0) and not validator.judge(zero, 3)
    assert validator.judge(positive, 5) and not validator.judge(positive, 0)


def test_run_checks_reports_pass_fail_and_error_without_stopping() -> None:
    checks = [
        validator.Check("ok", "SELECT ok", "zero"),
        validator.Check("bad", "SELECT bad", "positive"),
        validator.Check("boom", "SELECT boom FROM missing", "zero"),
    ]
    cursor = FakeCursor(value=0, fail_on="missing")
    results = validator.run_checks(cursor, checks)
    assert [r["status"] for r in results] == ["pass", "fail", "error"]
    assert "table not found" in results[2]["error"]


def test_null_aggregate_counts_as_zero() -> None:
    check = validator.Check("n", "SELECT sum(x)", "positive")
    assert validator.run_checks(FakeCursor(value=None), [check])[0]["status"] == "fail"
