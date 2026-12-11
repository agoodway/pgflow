CREATE EXTENSION IF NOT EXISTS pg_trgm;

--SPLIT--

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_step_tasks_active_errors
ON $SCHEMA$.step_tasks (run_id)
WHERE error_message IS NOT NULL AND status <> 'completed';

--SPLIT--

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_step_states_error_message_trgm
ON $SCHEMA$.step_states USING gin (error_message gin_trgm_ops)
WHERE error_message IS NOT NULL;

--SPLIT--

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_step_tasks_error_message_trgm
ON $SCHEMA$.step_tasks USING gin (error_message gin_trgm_ops)
WHERE error_message IS NOT NULL;
