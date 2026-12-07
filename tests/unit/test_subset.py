"""Check deterministic cohort selection and immutable Bronze publication."""

from datetime import date
from io import BytesIO
from pathlib import Path
from unittest.mock import Mock

import pytest
from botocore.exceptions import ClientError

from skl.ingestion.fixture import generate_fixture
from skl.ingestion.openalex_downloader import (
    ENTITIES,
    LockedSubset,
    Shard,
    SubsetSpec,
    put_immutable,
    select_shards,
)


def test_smaller_budget_is_nested() -> None:
    """Changes in upstream manifest ordering leave selected cohorts unchanged."""
    candidates = {
        entity: [
            Shard(
                entity=entity,
                key=f"data/jsonl/{entity}/updated_date=2025-01-01/part_{i}.gz",
                size=10,
                etag="test",
            )
            for i in range(10)
        ]
        for entity in ENTITIES
    }
    spec = SubsetSpec(
        version=1,
        source_prefix="data/jsonl",
        seed="test",
        target_bytes=100,
        min_bytes=50,
        max_bytes=200,
        entity_weights=dict.fromkeys(ENTITIES, 1),
    )
    small = select_shards(candidates, spec)
    large = select_shards(candidates, spec.model_copy(update={"target_bytes": 150}))
    reversed_candidates = {entity: shards[::-1] for entity, shards in candidates.items()}
    assert select_shards(reversed_candidates, spec) == small
    assert len(small) == 10
    assert len(large) == 15
    assert {shard.key for shard in small} < {shard.key for shard in large}
    with pytest.raises(ValueError, match="Duplicate"):
        LockedSubset(
            source="synthetic",
            source_bucket="fixture",
            snapshot_date=date(2025, 1, 1),
            manifest_sha256={},
            shards=[*small, small[0]],
        )


def test_fixture_has_stable_cohort_id(tmp_path: Path) -> None:
    """Fixture generation creates identical compressed bytes and manifest lineage."""
    left = generate_fixture(tmp_path / "left")
    right = generate_fixture(tmp_path / "right")
    assert left.dataset_id == right.dataset_id
    assert (
        LockedSubset.model_validate_json(
            (tmp_path / "left" / "manifest.json").read_bytes()
        ).dataset_id
        == left.dataset_id
    )


def test_precondition_does_not_overwrite_existing_object() -> None:
    """A racing upload succeeds only if the winner archived the same bytes."""
    client = Mock()
    client.put_object.side_effect = ClientError(
        {
            "Error": {"Code": "PreconditionFailed"},
            "ResponseMetadata": {"HTTPStatusCode": 412},
        },
        "PutObject",
    )
    client.head_object.return_value = {"ContentLength": 1, "Metadata": {"sha256": "match"}}
    put_immutable(client, "raw", "object", BytesIO(b"x"), 1, {"sha256": "match"})
    assert client.put_object.call_args.kwargs["IfNoneMatch"] == "*"
    with pytest.raises(ValueError, match="conflicts"):
        put_immutable(client, "raw", "object", BytesIO(b"y"), 1, {"sha256": "different"})


def test_demo_shards_are_deterministic(tmp_path: Path) -> None:
    """The lab fixture carries reproducible works and preserves gzip shard boundaries."""
    import gzip
    import json

    from skl.ingestion.synthetic import generate_demo

    root = tmp_path / "demo"
    demo = generate_demo(root, works=72, seed=42, rows_per_shard=16)
    assert (
        demo.dataset_id
        == generate_demo(tmp_path / "replica", works=72, seed=42, rows_per_shard=16).dataset_id
    )
    works = [
        json.loads(line)
        for shard in demo.shards
        if shard.entity == "works"
        for line in gzip.decompress((root / shard.key).read_bytes()).splitlines()
    ]
    assert len(works) == 72
    assert {work["publication_year"] for work in works} == set(range(2018, 2026))
    assert all(len(work["authorships"]) >= 1 for work in works)
    assert any(work["referenced_works"] for work in works)
