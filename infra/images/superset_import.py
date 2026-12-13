"""Import the dashboard bundle and overwrite every object it defines.

`superset import-dashboards` overwrites only the dashboard: an existing database connection,
dataset or chart with the same UUID keeps its old definition. Import each object type with
its own command and ``overwrite=True`` so the checked-in export is the source of truth.

Usage (inside the Superset container): python superset_import.py BUNDLE.zip USERNAME
"""

import sys
import zipfile
from typing import Any

import yaml
from flask import g
from superset import security_manager
from superset.app import create_app


def read_bundle(path: str) -> dict[str, str]:
    """Return the bundle's files keyed by path below its single root folder."""
    with zipfile.ZipFile(path) as archive:
        return {
            name.split("/", 1)[1]: archive.read(name).decode("utf-8")
            for name in archive.namelist()
            if not name.endswith("/") and "/" in name
        }


def subset(files: dict[str, str], model: str, prefixes: tuple[str, ...]) -> dict[str, str]:
    """Select the files one import command accepts and label the bundle with its model."""
    metadata: dict[str, Any] = yaml.safe_load(files["metadata.yaml"])
    selected = {name: body for name, body in files.items() if name.startswith(prefixes)}
    selected["metadata.yaml"] = yaml.safe_dump({**metadata, "type": model})
    return selected


def main() -> None:
    """Import databases, datasets, charts and the dashboard, overwriting existing objects."""
    bundle, username = sys.argv[1], sys.argv[2]
    app = create_app()
    with app.app_context():
        from superset.commands.chart.importers.dispatcher import ImportChartsCommand
        from superset.commands.dashboard.importers.dispatcher import ImportDashboardsCommand
        from superset.commands.database.importers.dispatcher import ImportDatabasesCommand
        from superset.commands.dataset.importers.dispatcher import ImportDatasetsCommand

        user = security_manager.find_user(username=username)
        if user is None:
            raise SystemExit(f"Unknown Superset user: {username}")
        g.user = user
        files = read_bundle(bundle)
        ImportDatabasesCommand(subset(files, "Database", ("databases/",)), overwrite=True).run()
        ImportDatasetsCommand(
            subset(files, "SqlaTable", ("databases/", "datasets/")), overwrite=True
        ).run()
        ImportChartsCommand(
            subset(files, "Slice", ("databases/", "datasets/", "charts/")), overwrite=True
        ).run()
        ImportDashboardsCommand(files, overwrite=True).run()
        print(f"Imported {sum(name.endswith('.yaml') for name in files)} files with overwrite")


if __name__ == "__main__":
    main()
