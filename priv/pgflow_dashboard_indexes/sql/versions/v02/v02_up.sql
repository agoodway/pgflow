-- An interrupted concurrent build leaves an invalid index behind. These names
-- are new in V02, so drop any leftover instead of adopting it.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

--SPLIT--

DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_step_tasks_active_errors;

--SPLIT--

CREATE INDEX CONCURRENTLY idx_step_tasks_active_errors
ON $SCHEMA$.step_tasks (run_id)
WHERE error_message IS NOT NULL AND status <> 'completed';

--SPLIT--

DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_step_states_error_message_trgm;

--SPLIT--

CREATE INDEX CONCURRENTLY idx_step_states_error_message_trgm
ON $SCHEMA$.step_states USING gin (error_message gin_trgm_ops)
WHERE error_message IS NOT NULL;

-- step_tasks.error_message has no trigram index on purpose: every status change
-- of a task with an error would rewrite it, which slows retries several times over.
