"""Generate deterministic scholarly cohorts for the deployed lab."""

import gzip
import json
from collections.abc import Iterable, Iterator
from datetime import date
from hashlib import file_digest
from itertools import islice
from pathlib import Path
from random import Random
from typing import Any

from skl.ingestion.openalex_downloader import Entity, LockedSubset, Shard, json_bytes

_RELEASE = date(2025, 1, 2)
_COUNTRIES = ("VN", "JP", "US", "GB", "DE", "SG", "AU", "FR", "CA", "KR")
_FIELDS = (
    ("Distributed Data Systems", "Computer Science", "Physical Sciences"),
    ("Scholarly Networks", "Information Science", "Social Sciences"),
    ("Renewable Energy Storage", "Engineering", "Physical Sciences"),
    ("Coastal Biodiversity", "Ecology", "Life Sciences"),
    ("Urban Mobility", "Transportation", "Social Sciences"),
    ("Clinical Decision Support", "Medicine", "Health Sciences"),
    ("Language Education", "Education", "Social Sciences"),
    ("Agricultural Robotics", "Engineering", "Physical Sciences"),
)


def _entity(prefix: str, number: int, name: str, **attributes: Any) -> dict[str, Any]:
    return {"id": f"https://openalex.org/{prefix}{number}", "display_name": name, **attributes}


def _shards(
    root: Path, entity: Entity, records: Iterable[dict[str, Any]], rows_per_shard: int
) -> Iterator[Shard]:
    pending = iter(records)
    part = 0
    while batch := list(islice(pending, rows_per_shard)):
        key = f"data/jsonl/{entity}/updated_date={_RELEASE}/part_{part:04}.gz"
        path = root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        with (
            path.open("wb") as output,
            gzip.GzipFile(
                filename="",
                mode="wb",
                compresslevel=5,
                fileobj=output,
                mtime=0,
            ) as compressed,
        ):
            for record in batch:
                compressed.write(
                    json.dumps(
                        record,
                        sort_keys=True,
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ).encode()
                    + b"\n"
                )
        with path.open("rb") as handle:
            sha256 = file_digest(handle, "sha256").hexdigest()
        yield Shard(entity=entity, key=key, size=path.stat().st_size, etag=sha256)
        part += 1


def _works(
    count: int,
    rng: Random,
    authors: list[dict[str, Any]],
    institutions: list[dict[str, Any]],
    topics: list[dict[str, Any]],
    sources: list[dict[str, Any]],
) -> Iterator[dict[str, Any]]:
    for work_id in range(1, count + 1):
        year = 2018 + (work_id - 1) * 8 // count
        share = 0.04 + 0.06 * (year - 2018)
        topic_no = 0 if rng.random() < share else rng.randrange(1, len(topics))
        topic = topics[topic_no]
        venue = rng.choice(sources)
        oa_status = rng.choice(["gold", "green", "hybrid"]) if rng.random() < 0.47 else "closed"
        author_indices = rng.sample(
            range(len(authors)), 18 if work_id % 211 == 0 else rng.randint(1, 5)
        )
        authorships = []
        for position, index in enumerate(author_indices):
            institution = (
                institutions[0]
                if rng.random() < 0.30
                else institutions[(index + rng.randrange(8)) % len(institutions)]
            )
            authorships.append(
                {
                    "author": authors[index],
                    "institutions": [] if index % 31 == 0 else [institution],
                    "author_position": "first"
                    if position == 0
                    else ("last" if position == len(author_indices) - 1 else "middle"),
                    "is_corresponding": position == 0,
                }
            )
        references = rng.sample(range(1, work_id), min(work_id - 1, rng.randint(0, 10)))
        keywords = ("Methods", "Applications", "Evaluation", "Survey", "Case Study")
        yield _entity(
            "W",
            work_id,
            f"{rng.choice(keywords)} in {topic['display_name']} ({work_id})",
            publication_year=year,
            type="article",
            cited_by_count=int(rng.paretovariate(1.35) * (2026 - year)) - 1,
            authorships=authorships,
            primary_topic=topic,
            topics=[{**topic, "score": 0.94}],
            primary_location={"source": venue},
            open_access={
                "oa_status": oa_status,
                "is_oa": oa_status != "closed",
            },
            referenced_works=[f"https://openalex.org/W{ref}" for ref in references],
        )


def generate_demo(
    root: Path, works: int, seed: int = 42, rows_per_shard: int = 2048
) -> LockedSubset:
    """Write a reproducible, parameterized synthetic OpenAlex-shaped dataset."""
    if works < 1 or rows_per_shard < 1:
        raise ValueError("Works and rows per shard must be positive")
    authors = [_entity("A", n, f"Demo Researcher {n:04}") for n in range(1, 601)]
    institutions = [
        _entity(
            "I",
            n,
            f"{country} {('University', 'Research Institute', 'College')[n % 3]} {n:02}",
            country_code=country,
            type="education",
        )
        for n in range(1, 61)
        for country in [_COUNTRIES[(n - 1) % len(_COUNTRIES)]]
    ]
    topics = [
        _entity(
            "T",
            n,
            title,
            domain={"display_name": domain},
            field={"display_name": field},
            subfield={"display_name": title},
        )
        for n, (title, field, domain) in enumerate(_FIELDS, 1)
    ]
    sources = [
        _entity(
            "S",
            n,
            f"Journal of {_FIELDS[(n - 1) % len(_FIELDS)][0]} {n:02}",
            type="journal",
            is_oa=n % 3 == 0,
        )
        for n in range(1, 25)
    ]
    entities: dict[Entity, Iterable[dict[str, Any]]] = {
        "works": _works(works, Random(seed), authors, institutions, topics, sources),
        "authors": (
            {**author, "works_count": index % 60 + 10, "cited_by_count": index * 5}
            for index, author in enumerate(authors, 1)
            if index % 5 != 0
        ),
        "institutions": institutions[:-5],
        "topics": topics,
        "sources": sources,
    }
    shards = [
        shard
        for entity, records in entities.items()
        for shard in _shards(root, entity, records, rows_per_shard)
    ]
    cohort = LockedSubset(
        source="synthetic",
        source_bucket="fixture",
        snapshot_date=_RELEASE,
        manifest_sha256={},
        shards=shards,
    )
    (root / "manifest.json").write_bytes(json_bytes(cohort.model_dump(mode="json")))
    return cohort
