FROM apache/superset:4.0.2

USER root
RUN pip install --no-cache-dir "trino[sqlalchemy]>=0.329.0"
USER superset
