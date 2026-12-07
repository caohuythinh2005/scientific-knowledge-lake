"""Stage the locked public pilot shards in a fresh local directory for Spark."""

import argparse
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from skl.ingestion.openalex_downloader import LockedSubset, Shard


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("lock", type=Path)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    subset = LockedSubset.model_validate_json(args.lock.read_bytes())
    if subset.source_bucket != "openalex" or subset.total_bytes > 600_000_000:
        parser.error("Use the bounded OpenAlex pilot lock")
    args.directory.mkdir(parents=True, exist_ok=False)

    def copy(shard: Shard) -> None:
        target = args.directory / shard.key
        target.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run([
            "curl", "--fail", "--silent", "--show-error", "--retry", "3",
            "--header", f"If-Match: {shard.etag}", "--output", str(target),
            f"https://openalex.s3.amazonaws.com/{shard.key}",
        ], check=True)
        if target.stat().st_size != shard.size:
            raise ValueError(f"Incomplete download of {shard.key}")

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(copy, subset.shards))
    (args.directory / "manifest.json").write_bytes(args.lock.read_bytes())


if __name__ == "__main__":
    main()
