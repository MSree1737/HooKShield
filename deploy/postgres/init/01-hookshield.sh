#!/bin/bash
# Runs once, as the postgres superuser, when the data volume is empty.
# The app connects as a NON-superuser role that owns only its own database. The vector extension
# needs superuser to create, so it is created here; Flyway's CREATE EXTENSION IF NOT EXISTS is then a no-op.
set -euo pipefail
: "${HOOKSHIELD_DB_PASSWORD:?HOOKSHIELD_DB_PASSWORD must be set}"

psql -v ON_ERROR_STOP=1 --username postgres --dbname postgres \
     -v app_pw="$HOOKSHIELD_DB_PASSWORD" <<'SQL'
CREATE ROLE hookshield LOGIN PASSWORD :'app_pw' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE hookshield OWNER hookshield;
SQL

psql -v ON_ERROR_STOP=1 --username postgres --dbname hookshield <<'SQL'
CREATE EXTENSION IF NOT EXISTS vector;
REVOKE ALL ON DATABASE hookshield FROM PUBLIC;
SQL
