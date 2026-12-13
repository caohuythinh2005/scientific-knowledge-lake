"""Discover the ordered Spark SQL definitions used to publish Gold tables."""

import argparse
import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class GoldQuery:
    name: str
    sql: str
    partition_by: tuple[str, ...]
    is_view: bool


def load_queries(root: Path) -> tuple[GoldQuery, ...]:
    """Read numbered SQL files in order and validate their output names."""
    queries = []
    names = set()
    for path in sorted(root.glob("*.sql")):
        match = re.fullmatch(r"[0-9]{2}_([a-z][a-z_0-9]*)", path.stem)
        if match is None:
            raise ValueError(f"Use a numbered SQL filename such as 10_publications.sql: {path}")
        name = match[1]
        if name in names or name.startswith("silver_"):
            raise ValueError(f"Duplicate or reserved Gold query name: {name}")
        names.add(name)
        sql = path.read_text(encoding="utf-8")
        is_view = bool(re.search(r"^--\s*view\s*$", sql, re.MULTILINE))
        partition = re.search(r"^--[ \t]*partition-by:[ \t]*([^\n]+)", sql, re.MULTILINE)
        columns = tuple(col.strip() for col in partition[1].split(",")) if partition else ()
        if columns and (is_view or any(not re.fullmatch(r"[a-z][a-z0-9_]*", c) for c in columns)):
            raise ValueError(f"Invalid partition-by directive in {path}")
        queries.append(GoldQuery(name, sql, columns, is_view))
    if not any(not query.is_view for query in queries):
        raise ValueError(f"No Gold table queries found in {root}")
    return tuple(queries)


def main() -> None:
    """Print the Gold table names declared in a directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    for query in load_queries(parser.parse_args().root):
        if not query.is_view:
            print(query.name)


if __name__ == "__main__":
    main()
