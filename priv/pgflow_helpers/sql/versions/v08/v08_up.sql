-- Durable schedule table for the Elixir/OTP cron fallback.
-- Intentionally omits a foreign key to pgflow.flows so schedules survive
-- local flow recompilation (matching pg_cron's cron.job behavior).
CREATE TABLE IF NOT EXISTS $SCHEMA$.cron_schedules (
  flow_slug        text PRIMARY KEY,
  cron_expression  text NOT NULL,
  input            jsonb NOT NULL DEFAULT '{}'::jsonb,
  timezone         text NOT NULL DEFAULT 'Etc/UTC',
  active           boolean NOT NULL DEFAULT true,
  next_run_at      timestamptz,
  last_run_at      timestamptz,
  last_run_id      uuid,
  inserted_at      timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);

--SPLIT--

CREATE INDEX IF NOT EXISTS idx_cron_schedules_due
  ON $SCHEMA$.cron_schedules (next_run_at)
  WHERE active AND next_run_at IS NOT NULL;

--SPLIT--

-- READ: Report whether pg_cron is installed, bound to this database, and usable
-- by the invoking role. Intentionally does not probe cron.job so runtime table
-- errors on a pg_cron-configured database stay surfaced rather than flipping
-- backends silently.
CREATE OR REPLACE FUNCTION $SCHEMA$.pg_cron_available()
RETURNS boolean
LANGUAGE plpgsql
STABLE
SECURITY INVOKER
SET search_path = ''
AS $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_catalog.pg_extension
    WHERE extname = 'pg_cron'
  ) THEN
    RETURN false;
  END IF;

  IF NOT COALESCE(
    pg_catalog.current_setting('cron.database_name', true) = pg_catalog.current_database(),
    false
  ) THEN
    RETURN false;
  END IF;

  IF pg_catalog.to_regnamespace('cron') IS NULL THEN
    RETURN false;
  END IF;

  RETURN pg_catalog.has_schema_privilege('cron', 'USAGE');
EXCEPTION
  WHEN insufficient_privilege THEN
    RETURN false;
END;
$$;

--SPLIT--

-- WRITE: Register or update a recurring cron schedule using pg_cron or the
-- Elixir cron_schedules fallback table, returning the resolved backend name.
CREATE OR REPLACE FUNCTION $SCHEMA$.schedule_cron(
  p_flow_slug text,
  p_cron_expression text,
  p_input jsonb DEFAULT '{}'::jsonb,
  p_timezone text DEFAULT 'Etc/UTC',
  p_backend text DEFAULT 'auto'
)
RETURNS text
LANGUAGE plpgsql
VOLATILE
SECURITY INVOKER
SET search_path = ''
AS $$
DECLARE
  v_backend text;
  v_input jsonb := COALESCE(p_input, '{}'::jsonb);
  v_timezone text := COALESCE(NULLIF(pg_catalog.btrim(p_timezone), ''), 'Etc/UTC');
BEGIN
  IF p_backend IS NULL OR p_backend NOT IN ('auto', 'pg_cron', 'elixir') THEN
    RAISE EXCEPTION 'Invalid cron backend: %. Expected auto, pg_cron, or elixir.',
      COALESCE(p_backend, '<null>');
  END IF;

  IF NOT COALESCE($SCHEMA$.is_valid_slug(p_flow_slug), false) THEN
    RAISE EXCEPTION 'Invalid flow slug: %', COALESCE(p_flow_slug, '<null>');
  END IF;

  IF p_cron_expression IS NULL OR pg_catalog.btrim(p_cron_expression) = '' THEN
    RAISE EXCEPTION 'Cron expression must not be empty';
  END IF;

  IF p_backend = 'auto' THEN
    IF $SCHEMA$.pg_cron_available() THEN
      v_backend := 'pg_cron';
    ELSE
      v_backend := 'elixir';
    END IF;
  ELSE
    v_backend := p_backend;
  END IF;

  IF v_backend = 'pg_cron' THEN
    PERFORM cron.schedule(
      'pgflow:' || p_flow_slug,
      p_cron_expression,
      pg_catalog.format(
        'SELECT $SCHEMA$.start_flow(%L, %L::jsonb)',
        p_flow_slug,
        v_input::text
      )
    );

    RETURN 'pg_cron';
  END IF;

  INSERT INTO $SCHEMA$.cron_schedules AS cs (
    flow_slug,
    cron_expression,
    input,
    timezone,
    active,
    next_run_at,
    inserted_at,
    updated_at
  )
  VALUES (
    p_flow_slug,
    p_cron_expression,
    v_input,
    v_timezone,
    true,
    NULL,
    now(),
    now()
  )
  ON CONFLICT (flow_slug) DO UPDATE
    SET cron_expression = EXCLUDED.cron_expression,
        input = EXCLUDED.input,
        timezone = EXCLUDED.timezone,
        active = true,
        next_run_at = CASE
          WHEN cs.cron_expression IS NOT DISTINCT FROM EXCLUDED.cron_expression
           AND cs.timezone IS NOT DISTINCT FROM EXCLUDED.timezone
          THEN cs.next_run_at
          ELSE NULL
        END,
        updated_at = now();

  RETURN 'elixir';
END;
$$;

--SPLIT--

-- WRITE: Remove a recurring cron schedule from the requested backend (or both
-- when p_backend = 'auto' and pg_cron is available). pg_cron removals are
-- owner-scoped to CURRENT_USER.
CREATE OR REPLACE FUNCTION $SCHEMA$.unschedule_cron(
  p_flow_slug text,
  p_backend text DEFAULT 'auto'
)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY INVOKER
SET search_path = ''
AS $$
BEGIN
  IF p_backend IS NULL OR p_backend NOT IN ('auto', 'pg_cron', 'elixir') THEN
    RAISE EXCEPTION 'Invalid cron backend: %. Expected auto, pg_cron, or elixir.',
      COALESCE(p_backend, '<null>');
  END IF;

  IF NOT COALESCE($SCHEMA$.is_valid_slug(p_flow_slug), false) THEN
    RAISE EXCEPTION 'Invalid flow slug: %', COALESCE(p_flow_slug, '<null>');
  END IF;

  IF p_backend IN ('elixir', 'auto') THEN
    DELETE FROM $SCHEMA$.cron_schedules
    WHERE flow_slug = p_flow_slug;
  END IF;

  IF p_backend = 'pg_cron' OR (p_backend = 'auto' AND $SCHEMA$.pg_cron_available()) THEN
    PERFORM cron.unschedule(j.jobid)
    FROM cron.job AS j
    WHERE j.jobname = 'pgflow:' || p_flow_slug
      AND j.username = CURRENT_USER;
  END IF;
END;
$$;
