DROP FUNCTION IF EXISTS $SCHEMA$.unschedule_cron(text, text);

--SPLIT--

DROP FUNCTION IF EXISTS $SCHEMA$.schedule_cron(text, text, jsonb, text, text);

--SPLIT--

DROP FUNCTION IF EXISTS $SCHEMA$.pg_cron_available();

--SPLIT--

DROP TABLE IF EXISTS $SCHEMA$.cron_schedules;
