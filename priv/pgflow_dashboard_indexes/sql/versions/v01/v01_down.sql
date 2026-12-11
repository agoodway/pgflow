DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_step_tasks_status;

--SPLIT--

DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_step_states_status;

--SPLIT--

DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_runs_completed_at;

--SPLIT--

DROP INDEX CONCURRENTLY IF EXISTS $SCHEMA$.idx_runs_flow_status_started;

--SPLIT--

DROP VIEW IF EXISTS $SCHEMA$.dashboard_indexes_version;
