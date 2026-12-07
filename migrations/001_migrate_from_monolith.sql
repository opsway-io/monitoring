-- Opsway Monitoring Standalone Database Migration (opsway -> opsway_monitoring)
-- Run against the opsway_monitoring database after schema AutoMigrate has completed.
-- Idempotent: uses ON CONFLICT DO NOTHING and advances all sequences.

-- 1. Product-owned tenant settings table
CREATE TABLE IF NOT EXISTS monitoring_tenant_settings (
    team_id BIGINT PRIMARY KEY,
    retention_days INT NOT NULL DEFAULT 30,
    weekly_report_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. To sync live monitoring rows from monolith DB `opsway` into `opsway_monitoring` via psql/pg_dump:
--
--   pg_dump --data-only --column-inserts --on-conflict-do-nothing -U postgres -d opsway \
--     -t monitors -t monitor_settings -t monitor_steps -t monitor_assertions -t monitor_variables \
--     -t incidents -t incident_occurrences -t incident_comments \
--     -t alert_rules -t alert_triggers -t escalation_policies -t on_call_rotations \
--     -t escalation_jobs -t notification_jobs \
--     -t heartbeats -t maintenance -t maintenance_settings -t maintenance_monitors -t maintenance_comments \
--     -t status_pages -t status_page_groups -t status_page_monitors -t status_page_group_monitors -t status_page_subscribers \
--     -t changelogs -t changelog_entries -t changelog_entry_authors \
--     -t reports \
--   | psql -U postgres -d opsway_monitoring
--
-- 3. Seed tenant settings from monolith teams table (via dblink or psql pipe):
--   SELECT id, COALESCE(monitoring_retention_days, 30), COALESCE(weekly_report_enabled, true) FROM teams;
--
-- 4. Reset sequences after data sync:
DO $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN
        SELECT table_name, column_name, pg_get_serial_sequence(quote_ident(table_name), column_name) AS seq_name
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND column_default LIKE 'nextval(%'
    LOOP
        IF r.seq_name IS NOT NULL THEN
            EXECUTE format(
                'SELECT setval(%L, COALESCE((SELECT MAX(%I) FROM %I), 1), (SELECT COUNT(*) > 0 FROM %I))',
                r.seq_name, r.column_name, r.table_name, r.table_name
            );
        END IF;
    END LOOP;
END $$;
