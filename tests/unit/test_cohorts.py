"""Check the lock-file cohort registry used by the Kubernetes Silver/Gold runners."""

import json
import shutil
from pathlib import Path

import pytest

from skl.ingestion.cohorts import discover, load_cohort, select
from skl.ingestion.openalex_downloader import LockedSubset

REPO_ROOT = Path(__file__).resolve().parents[2]
COHORT_DIR = REPO_ROOT / "configs" / "scale"


def test_registry_ids_match_locked_subset_identity() -> None:
    """The stdlib helper derives the same dataset ID and size as LockedSubset."""
    cohorts = discover(COHORT_DIR)
    assert [cohort.name for cohort in cohorts] == ["05gb", "20gb", "39gb"]
    for cohort in cohorts:
        subset = LockedSubset.model_validate_json(cohort.lock_path.read_bytes())
        assert cohort.dataset_id == subset.dataset_id
        assert cohort.total_bytes == subset.total_bytes
        assert cohort.silver_namespace == f"silver_{cohort.name}"
        assert cohort.gold_namespace == f"gold_{cohort.name}"


def test_main_lock_is_the_39gb_cohort() -> None:
    """configs/subset.lock.json stays byte-identical to the registry's 39 GB cohort."""
    main_lock = (REPO_ROOT / "configs" / "subset.lock.json").read_bytes()
    assert main_lock == (COHORT_DIR / "39gb.lock.json").read_bytes()


def test_select_keeps_request_order_and_expands_all() -> None:
    assert [c.name for c in select(COHORT_DIR, ["39gb", "05gb"])] == ["39gb", "05gb"]
    assert [c.name for c in select(COHORT_DIR, ["all"])] == ["05gb", "20gb", "39gb"]


@pytest.mark.parametrize("names", [["5gb"], ["20gb", "20gb"], [], ["both"]])
def test_select_rejects_unknown_or_repeated_names(names: list[str]) -> None:
    with pytest.raises(ValueError, match="Choose distinct cohorts"):
        select(COHORT_DIR, names)


def test_load_rejects_edited_or_badly_named_locks(tmp_path: Path) -> None:
    source = COHORT_DIR / "05gb.lock.json"
    edited = tmp_path / "small.lock.json"
    edited.write_text(json.dumps(json.loads(source.read_bytes())), encoding="utf-8")
    with pytest.raises(ValueError, match="exactly as `skl plan`"):
        load_cohort(edited)
    renamed = tmp_path / "Five_GB.lock.json"
    shutil.copyfile(source, renamed)
    with pytest.raises(ValueError, match="Name cohort locks"):
        load_cohort(renamed)


def test_discover_rejects_duplicate_datasets(tmp_path: Path) -> None:
    for name in ("a", "b"):
        shutil.copyfile(COHORT_DIR / "05gb.lock.json", tmp_path / f"{name}.lock.json")
    with pytest.raises(ValueError, match="same dataset"):
        discover(tmp_path)
