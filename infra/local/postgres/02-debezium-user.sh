#!/bin/bash
# Least-privilege capture user: replication plus read access, nothing else.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
     -v pw="$DEBEZIUM_PASSWORD" <<'SQL'
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD :'pw';
GRANT USAGE ON SCHEMA source TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA source TO debezium;
SQL
