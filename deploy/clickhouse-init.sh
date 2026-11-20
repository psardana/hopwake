#!/bin/bash
# Two least-privilege users (ADR 0032): the collector may create its span
# tables and write to them, and read nothing else (not the payload samples); the journey service owns the hopwake database. The
# admin user from CLICKHOUSE_USER is for setting them up only.
set -euo pipefail
clickhouse client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -n <<SQL
CREATE USER IF NOT EXISTS hopwake_collector IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_COLLECTOR_PASSWORD}';
REVOKE ALL ON *.* FROM hopwake_collector;
GRANT CREATE DATABASE ON hopwake.* TO hopwake_collector;
GRANT CREATE TABLE, CREATE VIEW, INSERT, SELECT ON hopwake.otel_traces TO hopwake_collector;
GRANT CREATE TABLE, CREATE VIEW, INSERT, SELECT ON hopwake.otel_traces_trace_id_ts TO hopwake_collector;
GRANT CREATE TABLE, CREATE VIEW, INSERT, SELECT ON hopwake.otel_traces_trace_id_ts_mv TO hopwake_collector;
CREATE USER IF NOT EXISTS hopwake_journey IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_JOURNEY_PASSWORD}';
GRANT ALL ON hopwake.* TO hopwake_journey;
SQL
