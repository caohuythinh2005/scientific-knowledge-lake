#!/bin/sh
set -eu
superset db upgrade
superset init
python /app/skl/superset_bootstrap.py
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --timeout 120 'superset.app:create_app()'
