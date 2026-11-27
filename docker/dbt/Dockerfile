FROM python:3.11-slim

ENV PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DBT_PROFILES_DIR=/usr/app/dbt \
    DBT_LOG_PATH=/tmp/dbt_logs \
    DBT_TARGET_PATH=/tmp/dbt_target

RUN pip install --no-cache-dir \
    dbt-core==1.8.8 \
    dbt-clickhouse==1.8.5 && \
    mkdir -p /usr/app/dbt /tmp/dbt_logs /tmp/dbt_target

WORKDIR /usr/app/dbt

ENTRYPOINT ["dbt"]
CMD ["--help"]
