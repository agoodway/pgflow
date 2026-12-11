DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_step_tasks_error_message_trgm;

--SPLIT--

DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_step_states_error_message_trgm;

--SPLIT--

DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_step_tasks_active_errors;
