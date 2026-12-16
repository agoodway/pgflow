CREATE OR REPLACE VIEW $SCHEMA$.dashboard_indexes_version AS SELECT 1 AS placeholder;

--SPLIT--

-- Valid indexes from the original unversioned migration are reused by name.
-- Invalid ones, left by an interrupted concurrent build, are rebuilt. A plain
-- DROP INDEX locks the table, so fail rather than hold up workers behind it.
DO $$
DECLARE
  leftover regclass;
BEGIN
  PERFORM set_config('lock_timeout', '5s', true);

  FOR leftover IN
    SELECT indexrelid::regclass
    FROM pg_index
    WHERE NOT indisvalid
      AND indexrelid IN (
        to_regclass('$SCHEMA$.idx_runs_flow_status_started'),
        to_regclass('$SCHEMA$.idx_runs_completed_at'),
        to_regclass('$SCHEMA$.idx_step_states_status'),
        to_regclass('$SCHEMA$.idx_step_tasks_status')
      )
  LOOP
    EXECUTE format('DROP INDEX %s', leftover);
  END LOOP;
END $$;

--SPLIT--

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_flow_status_started
ON $SCHEMA$.runs (flow_slug, status, started_at DESC);

--SPLIT--

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_completed_at
ON $SCHEMA$.runs (completed_at DESC)
WHERE completed_at IS NOT NULL;

--SPLIT--

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_step_states_status
ON $SCHEMA$.step_states (run_id, status);

--SPLIT--

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_step_tasks_status
ON $SCHEMA$.step_tasks (run_id, step_slug, status);
