"""Discover the locked OpenAlex cohorts that the Kubernetes runners can publish.

Each cohort is one canonical lock file, ``<name>.lock.json``, in the cohort directory
(``configs/scale`` by default). Its dataset ID is derived from the lock content exactly as
``LockedSubset.dataset_id`` derives it, so adding a cohort never requires editing a script.
The module uses only the standard library so shell runners can call it with any ``python3``.
"""

import argparse
import hashlib
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

LOCK_SUFFIX = ".lock.json"
# Names feed Kubernetes Job names and Iceberg namespaces, so keep them short and plain.
_NAME = re.compile(r"[0-9a-z]{1,16}")
_DIGEST_CHARS = 24


@dataclass(frozen=True)
class Cohort:
    name: str
    dataset_id: str
    total_bytes: int
    lock_path: Path

    @property
    def silver_namespace(self) -> str:
        return f"silver_{self.name}"

    @property
    def gold_namespace(self) -> str:
        return f"gold_{self.name}"


def _canonical(value: object) -> bytes:
    """Match ``openalex_downloader.json_bytes`` without importing third-party packages."""
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode()


def load_cohort(lock_path: Path) -> Cohort:
    """Read one lock file and derive its content-addressed dataset ID."""
    name = lock_path.name.removesuffix(LOCK_SUFFIX)
    if not lock_path.name.endswith(LOCK_SUFFIX) or _NAME.fullmatch(name) is None:
        raise ValueError(f"Name cohort locks like 20gb{LOCK_SUFFIX}: {lock_path}")
    payload = lock_path.read_bytes()
    lock = json.loads(payload)
    if not isinstance(lock, dict) or _canonical(lock) != payload:
        raise ValueError(f"Write the lock exactly as `skl plan` does: {lock_path}")
    source, snapshot, shards = lock.get("source"), lock.get("snapshot_date"), lock.get("shards")
    if source != "openalex" or not isinstance(snapshot, str) or not isinstance(shards, list):
        raise ValueError(f"Not a locked OpenAlex cohort: {lock_path}")
    digest = hashlib.sha256(payload).hexdigest()[:_DIGEST_CHARS]
    total = sum(int(shard["size"]) for shard in shards)
    return Cohort(name, f"{source}-{snapshot}-{digest}", total, lock_path)


def discover(root: Path) -> tuple[Cohort, ...]:
    """Return every cohort in ``root``, smallest first."""
    cohorts = [load_cohort(path) for path in sorted(root.glob(f"*{LOCK_SUFFIX}"))]
    if not cohorts:
        raise ValueError(f"No *{LOCK_SUFFIX} cohort files in {root}")
    ids = [cohort.dataset_id for cohort in cohorts]
    if len(set(ids)) != len(ids):
        raise ValueError(f"Two cohort files in {root} lock the same dataset")
    return tuple(sorted(cohorts, key=lambda cohort: (cohort.total_bytes, cohort.name)))


def select(root: Path, names: list[str]) -> tuple[Cohort, ...]:
    """Resolve requested names in order; ``all`` expands to every cohort, smallest first."""
    available = discover(root)
    if names == ["all"]:
        return available
    by_name = {cohort.name: cohort for cohort in available}
    unknown = [name for name in names if name not in by_name]
    if unknown or not names or len(set(names)) != len(names):
        choices = ", ".join(by_name)
        raise ValueError(f"Choose distinct cohorts from: {choices}, or all (got {names})")
    return tuple(by_name[name] for name in names)


def main() -> None:
    """Print ``name, dataset ID, Silver namespace, Gold namespace, bytes`` as TSV rows."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("configs/scale"))
    parser.add_argument("names", nargs="*", default=["all"])
    args = parser.parse_args()
    try:
        cohorts = select(args.root, args.names)
    except (OSError, ValueError, KeyError, TypeError) as error:
        sys.exit(str(error))
    for cohort in cohorts:
        fields = (
            cohort.name,
            cohort.dataset_id,
            cohort.silver_namespace,
            cohort.gold_namespace,
            str(cohort.total_bytes),
        )
        print("\t".join(fields))


if __name__ == "__main__":
    main()
