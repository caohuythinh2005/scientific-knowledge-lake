"""Resolve a smaller cohort from the ranked prefixes in a frozen parent lock."""

import argparse
from pathlib import Path

from skl.ingestion.openalex_downloader import ENTITIES, LockedSubset, SubsetSpec, select_shards


def derive(parent: LockedSubset, recipe: SubsetSpec) -> LockedSubset:
    """Restrict a frozen release to a smaller budget without consulting a live manifest."""
    original = parent.recipe
    if original is None or recipe.target_bytes > original.target_bytes:
        raise ValueError("A smaller OpenAlex recipe and a real parent lock are required")
    if (recipe.seed, recipe.source_prefix, recipe.entity_weights) != (
        original.seed, original.source_prefix, original.entity_weights
    ):
        raise ValueError("Nested cohorts require identical seed, prefix and entity weights")
    candidates = {name: [s for s in parent.shards if s.entity == name] for name in ENTITIES}
    return LockedSubset(
        source_bucket=parent.source_bucket,
        snapshot_date=parent.snapshot_date,
        manifest_sha256=parent.manifest_sha256,
        recipe=recipe,
        shards=select_shards(candidates, recipe),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("parent", type=Path)
    parser.add_argument("recipe", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    subset = derive(LockedSubset.model_validate_json(args.parent.read_bytes()),
                    SubsetSpec.model_validate_json(args.recipe.read_bytes()))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as handle:
        handle.write(subset.model_dump_json(indent=2) + "\n")
    print(subset.dataset_id)


if __name__ == "__main__":
    main()
