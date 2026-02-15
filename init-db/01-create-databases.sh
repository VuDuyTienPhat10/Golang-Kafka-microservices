#!/bin/bash
set -e
export PGPASSWORD="${POSTGRES_PASSWORD}"
psql -v ON_ERROR_STOP=1 -U "${POSTGRES_USER}" -d postgres <<-EOSQL
CREATE DATABASE producer_db;
CREATE DATABASE consumer_db;
EOSQL
