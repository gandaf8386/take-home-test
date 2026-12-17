#!/bin/bash
# Runs once, on the first start of an empty data volume.
# To re-run it: docker compose down -v && docker compose up -d
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-EOSQL
    -- Airflow metadata
    CREATE ROLE airflow LOGIN PASSWORD '${AIRFLOW_DB_PASSWORD}';
    CREATE DATABASE airflow OWNER airflow;

    -- Warehouse: dbt and the loader connect as "dbt", which owns the database
    CREATE ROLE dbt LOGIN PASSWORD '${WAREHOUSE_PASSWORD}';
    CREATE DATABASE warehouse OWNER dbt;

    -- Group roles used by dbt grants (PII handling, see the design spec)
    CREATE ROLE analyst NOLOGIN;      -- can read marts (hashed / masked PII only)
    CREATE ROLE pii_reader NOLOGIN;   -- can additionally read the restricted pii schema
    -- Lets the dbt user verify the access model with SET ROLE analyst / pii_reader (both are NOLOGIN).
    -- INHERIT FALSE: dbt does not pick up the roles' privileges implicitly; it only switches to them on SET ROLE.
    GRANT analyst, pii_reader TO dbt WITH INHERIT FALSE, SET TRUE;
EOSQL
