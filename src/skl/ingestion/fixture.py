"""Generate a deterministic miniature OpenAlex cohort for end-to-end checks."""

import gzip
import hashlib
import json
from datetime import date
from pathlib import Path
from typing import Any

from skl.ingestion.openalex_downloader import Entity, LockedSubset, Shard, json_bytes


def generate_fixture(root: Path) -> LockedSubset:
    """Write synthetic gzip files with the same layout and schemas as OpenAlex."""

    def entity(kind: str, number: int, name: str, **attributes: Any) -> dict[str, Any]:
        return {"id": f"https://openalex.org/{kind}{number}", "display_name": name, **attributes}

    authors = [entity("A", 1, "Alex Morgan"), entity("A", 2, "Robin Shah")]
    institutions = [
        entity("I", 1, "North University", country_code="VN", type="education"),
        entity("I", 2, "South Research Center", country_code="JP", type="facility"),
    ]
    sources = [entity("S", 1, "Journal of Data Systems", is_oa=True)]
    topics = [
        entity("T", 1, "Distributed systems", domain={"display_name": "Physical Sciences"}),
        entity("T", 2, "Scholarly networks", domain={"display_name": "Social Sciences"}),
    ]
    works = []
    for index, (year, count, topic_no, collaborators, refs) in enumerate(
        [
            (2022, 0, 0, [0], []),
            (2023, 3, 0, [0, 1], [1, 999]),
            (2023, 12, 1, [1], [1, 2]),
            (2024, 53, 0, [0, 1], [2, 3, 3]),
            (2024, 120, 0, [0], [4]),
        ],
        start=1,
    ):
        topic = topics[topic_no]
        works.append(
            entity(
                "W",
                index,
                f"Fixture work {index}",
                type="article",
                publication_year=year,
                cited_by_count=count,
                open_access={
                    "is_oa": index % 2 == 0,
                    "oa_status": "gold" if index % 2 == 0 else "closed",
                },
                primary_location={"source": sources[0]},
                primary_topic=topic,
                topics=[{**topic, "score": 0.95}],
                referenced_works=[f"https://openalex.org/W{ref}" for ref in refs],
                authorships=[
                    {
                        "author": authors[number],
                        "institutions": [institutions[number]],
                        "author_position": "first" if i == 0 else "last",
                        "is_corresponding": i == 0,
                    }
                    for i, number in enumerate(collaborators)
                ],
            )
        )
    subsets: dict[Entity, list[dict[str, Any]]] = {
        "works": works,
        "authors": [{**authors[0], "works_count": 50, "cited_by_count": 150}],
        "institutions": institutions[:1],
        "topics": topics[:1],
        "sources": sources,
    }
    shards = []
    for name, records in subsets.items():
        data = (
            b"\n".join(
                json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
                for record in records
            )
            + b"\n"
        )
        payload = gzip.compress(data, mtime=0)
        key = f"data/jsonl/{name}/updated_date=2025-01-01/part_0000.gz"
        path = root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(payload)
        shards.append(
            Shard(entity=name, key=key, size=len(payload), etag=hashlib.sha256(payload).hexdigest())
        )
    manifest = LockedSubset(
        source="synthetic",
        source_bucket="fixture",
        snapshot_date=date(2025, 1, 1),
        manifest_sha256={},
        shards=shards,
    )
    (root / "manifest.json").write_bytes(json_bytes(manifest.model_dump(mode="json")))
    return manifest
