FROM apache/superset:4.1.2
USER root
RUN pip install --no-cache-dir 'trino[sqlalchemy]==0.340.0' 'psycopg2-binary==2.9.11'
COPY infra/images/superset_config.py infra/images/superset_bootstrap.py infra/images/superset_import.py infra/images/start-local.sh /app/skl/
COPY dashboard/superset/export /app/skl/export
RUN python -m zipfile -c /app/skl/dashboard.zip /app/skl/export
ENV SUPERSET_CONFIG_PATH=/app/skl/superset_config.py
USER superset
