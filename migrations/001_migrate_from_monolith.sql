-- Idempotent migration script to provision opsway_monitoring logical database
-- on the shared CNPG PostgreSQL cluster (postgres-cnpg-rw.postgres:5432).
-- Run once as postgres superuser before cutting over Monitoring workloads.

-- 1. Provision isolated role & database
-- CREATE ROLE opsway_monitoring WITH LOGIN PASSWORD '<SOPS_SECRET>';
-- CREATE DATABASE opsway_monitoring OWNER opsway_monitoring;

-- 2. After pg_dump/pg_restore of the 25 Monitoring tables from opsway -> opsway_monitoring,
--    seed monitoring_tenant_settings from legacy teams columns:
CREATE TABLE IF NOT EXISTS monitoring_tenant_settings (
    team_id BIGINT PRIMARY KEY,
    retention_days INT NOT NULL DEFAULT 30,
    weekly_report_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
