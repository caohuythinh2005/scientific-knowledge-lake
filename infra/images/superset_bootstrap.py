"""Create the named Superset administrator once, using the Kubernetes Secret."""

import os

from superset import security_manager
from superset.app import create_app


def main() -> None:
    """Ensure the configured administrator exists after the database migration."""
    with create_app().app_context():
        name = os.environ["SUPERSET_ADMIN_USERNAME"]
        if security_manager.find_user(username=name) is None:
            user = security_manager.add_user(
                name,
                "Lakehouse",
                "Administrator",
                "skl-admin@example.invalid",
                security_manager.find_role("Admin"),
                os.environ["SUPERSET_ADMIN_PASSWORD"],
            )
            if not user:
                raise RuntimeError("Could not create the Superset administrator")


if __name__ == "__main__":
    main()
