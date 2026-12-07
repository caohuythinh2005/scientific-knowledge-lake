"""Validate checked-in OpenAlex subset recipes and locked cohort manifests (Part 1)."""

from pathlib import Path

from skl.ingestion.openalex_downloader import ENTITIES, LockedSubset, SubsetSpec

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_checked_in_subset_recipes_are_valid() -> None:
    """Main and scale-out subset recipes satisfy SubsetSpec schema and entity coverage."""
    recipes = [
        REPO_ROOT / "configs" / "subset_manifest.json",
        REPO_ROOT / "configs" / "scale" / "05gb.json",
        REPO_ROOT / "configs" / "scale" / "20gb.json",
    ]
    budgets: list[int] = []
    for path in recipes:
        spec = SubsetSpec.model_validate_json(path.read_bytes())
        assert set(spec.entity_weights) == set(ENTITIES)
        budgets.append(spec.target_bytes)
    # 5 GB < 20 GB < main (~40 GB)
    assert budgets[1] < budgets[2] < budgets[0]


def test_locked_subset_satisfies_project_budget_and_entities() -> None:
    """The checked-in locked OpenAlex cohort falls inside the 20-60 GB spec window."""
    lock_path = REPO_ROOT / "configs" / "subset.lock.json"
    subset = LockedSubset.model_validate_json(lock_path.read_bytes())
    assert subset.source == "openalex"
    assert 20_000_000_000 <= subset.total_bytes <= 60_000_000_000
    assert {shard.entity for shard in subset.shards} == set(ENTITIES)
    assert subset.dataset_id.startswith(f"openalex-{subset.snapshot_date.isoformat()}-")
