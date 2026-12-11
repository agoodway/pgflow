CREATE OR REPLACE VIEW $SCHEMA$.dashboard_indexes_version AS SELECT 1 AS placeholder;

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
