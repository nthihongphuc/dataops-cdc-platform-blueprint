#!/usr/bin/env bash
set -euo pipefail

CDC_USER="${PG_CDC_USER:-debezium_cdc}"
CDC_PASSWORD="${PG_CDC_PASSWORD:-CHANGE_ME_LOCAL_CDC_PWD}"

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname "$POSTGRES_DB" \
     -v cdc_user="$CDC_USER" \
     -v cdc_password="$CDC_PASSWORD" \
     -v admin_user="$POSTGRES_USER" \
     -v target_db="$POSTGRES_DB" <<'EOSQL'
SELECT format(
    'CREATE ROLE %I WITH LOGIN REPLICATION PASSWORD %L',
    :'cdc_user',
    :'cdc_password'
)
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = :'cdc_user'
)\gexec

SELECT format('GRANT CONNECT ON DATABASE %I TO %I', :'target_db', :'cdc_user')\gexec
SELECT format('GRANT USAGE ON SCHEMA public TO %I', :'cdc_user')\gexec
SELECT format(
    'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public GRANT SELECT ON TABLES TO %I',
    :'admin_user',
    :'cdc_user'
)\gexec
EOSQL
