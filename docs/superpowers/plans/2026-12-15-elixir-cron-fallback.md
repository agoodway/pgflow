# Elixir Cron Fallback Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Provide a first-class, multi-node-safe Elixir/OTP fallback for recurring cron scheduling when `pg_cron` is unavailable on PostgreSQL, with automatic detection (`cron_backend: :auto`), explicit deployment/API registration matching `pg_cron` semantics, full `PgFlow.Definitions` and Dashboard `/crons` parity, and portable compiler/migration SQL.

**Architecture:**
1. **Database layer (`PgFlow.HelpersMigration` V08):** Adds a durable `pgflow.cron_schedules` table (with no foreign key to `pgflow.flows` so schedules survive local recompilation, matching `cron.job`) plus three `SECURITY INVOKER` SQL helpers: `pgflow.pg_cron_available()`, `pgflow.schedule_cron/5`, and `pgflow.unschedule_cron/2`.
2. **Backend detection & shared expression logic (`PgFlow.Cron.Backend`, `PgFlow.Cron.Expression`):** Probes `pg_cron` usability in the current database (extension installed, `cron.database_name = current_database()`, and `USAGE` privilege on schema `cron`), caches the resolved backend per repo at supervisor boot via `:persistent_term`, and centralizes `:crontab` next-run calculation across `Definitions` and the scheduler.
3. **Supervised OTP ticker (`PgFlow.Cron.Scheduler`):** Added to `PgFlow.Supervisor` when `cron_backend in [:auto, :elixir]`. Uses `handle_continue` with backoff to resolve the backend, initializes `next_run_at` for newly inserted SQL-migrated rows, and claims due rows atomically with `SELECT ... FOR UPDATE SKIP LOCKED` in the same transaction as `pgflow.start_flow` — giving exactly-once firing across N nodes, PgBouncer transaction-mode safety, and immunity to node clock skew.
4. **Operational API, compilers, generators & Dashboard:** `PgFlow.Definitions` routes `get_cron`, `list_crons`, `count_crons`, `unschedule`, and new `schedule`/`set_cron_active` functions by resolved backend. `FlowCompiler` / `JobCompiler` and `mix pgflow.gen.{flow,job}_migration` default to portable `SELECT pgflow.schedule_cron(...)` / `SELECT pgflow.unschedule_cron(...)` SQL (with explicit `--cron-backend pg_cron|elixir|auto` overrides). Dashboard `/crons` views work seamlessly on both backends and degrade cleanly if cron is unavailable or disabled.

**Tech Stack:** Elixir 1.18+, OTP (`GenServer`, `Supervisor`, `:persistent_term`), Ecto/Postgrex, `EctoEvolver`, `NimbleOptions`, `Crontab`, PostgreSQL 17+, ExUnit integration tests.

---

## Global Constraints

- **Upstream compatibility:** `pgflow.cron_schedules`, `pgflow.pg_cron_available`, `pgflow.schedule_cron`, and `pgflow.unschedule_cron` are Elixir-only helpers installed by `PgFlow.HelpersMigration` V08. Record all new columns, composite table type attributes, and functions in `test/support/upstream/manifest.json` and document them in `docs/UPSTREAM_COMPATIBILITY.md`. Do **not** modify core V01–V03 migrations or TypeScript-facing `pgflow.flows` / `pgflow.steps` / `pgflow.runs` tables.
- **No FK from `pgflow.cron_schedules` to `pgflow.flows`:** Upstream `pgflow.delete_flow_and_data/1` deletes from `pgflow.flows` during local recompilation. A `RESTRICT` FK would break local recompile; `ON DELETE CASCADE` would wipe schedules on recompile. Keep `flow_slug text PRIMARY KEY` without an FK (matching `cron.job`), use `INNER JOIN pgflow.flows` in `Definitions` read queries, and allow `unschedule` to remove dangling schedules.
- **Explicit registration semantics (matching `pg_cron`):** Worker startup (`PgFlow.FlowStarter` / `PgFlow.Worker.Bootstrap`) must **never** automatically register, overwrite, or unschedule cron entries. Scheduling stays an explicit deployment/migration operation (`FlowCompiler`/`JobCompiler`, `mix pgflow.gen.{flow,job}_migration`) or explicit API call (`PgFlow.Definitions.schedule/4`, `unschedule/3`, `set_cron_active/4`).
- **No silent backend flip on runtime table errors:** `pgflow.pg_cron_available()` checks `pg_extension` (`extname = 'pg_cron'`), `cron.database_name = current_database()`, and `has_schema_privilege('cron', 'USAGE')` — intentionally **not** failing over if `cron.job` itself is renamed/broken on a `pg_cron`-configured DB. This preserves the error contract in `test/pgflow/definitions_test.exs` (renaming `cron.job` returns `{:error, %Postgrex.Error{}}`).
- **No catch-up storms:** When a schedule is overdue (e.g. after downtime), `PgFlow.Cron.Scheduler` fires at most once and advances `next_run_at` to the next occurrence strictly after Postgres `now()`.
- **No `Process.sleep/1` in tests:** Expose deterministic `PgFlow.Cron.Scheduler.run_due/2` (accepting injectable `:now`) and synchronize GenServer calls with `:sys.get_state/1` / message assertions / `PgFlow.Test.WaitHelpers`.
- **Persistent-term hygiene in tests:** Any test that modifies `{PgFlow, :cron_backend, repo}`, `{PgFlow, :repo}`, or `{PgFlow, :config}` in `:persistent_term` must snapshot and restore (or erase) it in `on_exit`.
- **Quality gate:** `mix quality` (`compile --warnings-as-errors`, `deps.unlock --unused`, `format --check-formatted`, `sobelow --config`, `ex_dna`, `doctor`, `credo --strict`, `dialyzer`) must pass with zero new Credo suppressions.
- **Git hygiene:** Do not run `git commit`, `git push`, or `mix hex.publish` automatically unless asked; leave suggested commit messages per task.

## Idiomatic Code Requirement

Match this repository's existing style (`lib/pgflow/worker/stalled_task_recovery.ex`, `lib/pgflow/flow_starter.ex`, `lib/pgflow/definitions.ex`, `lib/pgflow/config.ex`):
- `@moduledoc`, `@doc` with examples/options, and `@spec` on every public function (`mix doctor` enforces coverage).
- Keep line length ≤ 120 characters (`.credo.exs`).
- Extract shared logic cleanly (e.g., `PgFlow.Cron.Expression`) so `mix ex_dna` reports zero duplicates.
- Define a catch-all `handle_info/2` clause in `PgFlow.Cron.Scheduler` (matching `StalledTaskRecovery` so stray messages like Swoosh test broadcasts never crash the scheduler).
- Wrap all SQL files in `SET search_path = ''` and separate top-level statements with `\n\n--SPLIT--\n\n`.

## Review Focus

- **Multi-node single-fire:** Two concurrent `Scheduler.run_due/2` tasks racing against the same due `pgflow.cron_schedules` row start **exactly one** flow run and advance `next_run_at` once (Task 4 test).
- **Transaction atomicity:** If `start_flow` fails with `{:error, {:flow_not_compiled, _}}`, `next_run_at` still advances so the scheduler never enters a tight error loop; if the transaction rolls back due to a DB error, `next_run_at` is unchanged so the tick retries safely (Task 4 test).
- **Split-brain safety:** When `cron_backend: :auto` resolves to `:pg_cron`, the OTP ticker stays idle and never double-fires; when `cron_backend: :elixir` is forced on a DB that also has active `pgflow:*` rows in `cron.job`, `Scheduler` logs a warning and `SchemaCheck.warnings/2` reports an advisory finding (Tasks 4 & 8).
- **SQL-migrated schedules (`next_run_at IS NULL`):** Inserting via `SELECT pgflow.schedule_cron(...)` leaves `next_run_at = NULL`; the first scheduler pass initializes `next_run_at` to the next future slot without retroactively firing immediately (Tasks 1 & 4 tests).
- **Re-scheduling idempotency:** Re-running `pgflow.schedule_cron` with the same expression and timezone preserves `next_run_at`; changing expression or timezone resets `next_run_at = NULL` for recomputation (Task 1 test).
- **Existing `pg_cron` tests stay green:** Every existing test in `test/pgflow/definitions_test.exs` (including `:not_owned` and `cron.job` rename error handling) passes unchanged (Task 5).
- **Portable default migrations:** `mix pgflow.gen.flow_migration` / `job_migration` emit `SELECT pgflow.schedule_cron(...)` / `SELECT pgflow.unschedule_cron(...)` by default and work on both `pg_cron`-enabled and `--no-cron` Postgres instances (Task 6).

---

### Task 1: Helpers Migration V08 (`pgflow.cron_schedules` and portable SQL cron helpers)

**Files:**
- Create: `priv/pgflow_helpers/sql/versions/v08/v08_up.sql`
- Create: `priv/pgflow_helpers/sql/versions/v08/v08_down.sql`
- Create: `lib/pgflow/migrations/versions/v08.ex`
- Modify: `lib/pgflow/helpers_migration.ex` (append `PgFlow.Migrations.Versions.V08`)
- Modify: `test/support/db/test_helpers.sql` (`pgflow_tests.reset_db()` clears `pgflow.cron_schedules` inside `BEGIN ... EXCEPTION WHEN undefined_table THEN NULL; END;`)
- Modify: `test/support/upstream/migrations.ex` (add `PgFlow.Upstream.HelpersV08Migration`)
- Test: `test/pgflow/migrations/versions/v08_test.exs` (unit) and `test/pgflow/upstream/helpers_v08_upgrade_test.exs` (`@moduletag :migration`)
- Update version assertions in existing tests:
  - `test/pgflow/migrations/versions/v07_test.exs` (change `== 7` to `>= 7`, matching `v06_test.exs`)
  - `test/pgflow_test.exs` (`bundled_helpers_version == 8`)
  - `test/mix/tasks/pgflow.check_schema_test.exs` (`HelpersMigration.current_version() == 8`)
  - `test/mix/tasks/pgflow.setup_test.exs` (`version: 8`)
  - `test/mix/tasks/pgflow.gen.helpers_migration_test.exs` (`version: 8`)
  - `test/pgflow/upstream/helpers_upgrade_test.exs` & `test/pgflow/upstream/helpers_v07_upgrade_test.exs` (update full-chain assertions to 8 where appropriate, keeping pinned V07 tests pinned to 7)

**Interfaces & SQL Contract:**
- Table `$SCHEMA$.cron_schedules`:
  ```sql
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
  ```
- Partial index:
  ```sql
  CREATE INDEX IF NOT EXISTS idx_cron_schedules_due
    ON $SCHEMA$.cron_schedules (next_run_at)
    WHERE active AND next_run_at IS NOT NULL;
  ```
- Function `$SCHEMA$.pg_cron_available() RETURNS boolean` (`LANGUAGE plpgsql STABLE SET search_path = ''`):
  - Returns `true` iff `pg_catalog.pg_extension` has `extname = 'pg_cron'`, `COALESCE(pg_catalog.current_setting('cron.database_name', true) = pg_catalog.current_database(), false)` is true, `pg_catalog.to_regnamespace('cron') IS NOT NULL`, and `pg_catalog.has_schema_privilege('cron', 'USAGE')` is true.
  - Catches `insufficient_privilege` and returns `false`.
- Function `$SCHEMA$.schedule_cron(p_flow_slug text, p_cron_expression text, p_input jsonb DEFAULT '{}'::jsonb, p_timezone text DEFAULT 'Etc/UTC', p_backend text DEFAULT 'auto') RETURNS text` (`LANGUAGE plpgsql SET search_path = ''`, `SECURITY INVOKER`):
  - Validates `p_backend IN ('auto', 'pg_cron', 'elixir')`; raises exception on unknown backend.
  - Validates `$SCHEMA$.is_valid_slug(p_flow_slug)`; raises exception on invalid slug.
  - Resolves backend (`'pg_cron'` when `p_backend = 'pg_cron'` or (`p_backend = 'auto'` and `$SCHEMA$.pg_cron_available()`), else `'elixir'`).
  - When `'pg_cron'`: calls `PERFORM cron.schedule('pgflow:' || p_flow_slug, p_cron_expression, format('SELECT %I.start_flow(%L, %L::jsonb)', '$SCHEMA$', p_flow_slug, COALESCE(p_input, '{}'::jsonb)::text));` and returns `'pg_cron'`.
  - When `'elixir'`: upserts into `$SCHEMA$.cron_schedules` with `active = true`, `next_run_at = NULL` on insert, and on conflict preserves `next_run_at` when `cron_expression` and `timezone` are unchanged (`IS NOT DISTINCT FROM`) or resets `next_run_at = NULL` when either changed; returns `'elixir'`.
- Function `$SCHEMA$.unschedule_cron(p_flow_slug text, p_backend text DEFAULT 'auto') RETURNS void` (`LANGUAGE plpgsql SET search_path = ''`, `SECURITY INVOKER`):
  - Validates `p_backend IN ('auto', 'pg_cron', 'elixir')` and `$SCHEMA$.is_valid_slug(p_flow_slug)`.
  - When `'elixir'`: deletes from `$SCHEMA$.cron_schedules WHERE flow_slug = p_flow_slug`.
  - When `'pg_cron'`: runs owner-scoped `PERFORM cron.unschedule(jobid) FROM cron.job WHERE jobname = 'pgflow:' || p_flow_slug AND username = CURRENT_USER`.
  - When `'auto'`: deletes from `$SCHEMA$.cron_schedules WHERE flow_slug = p_flow_slug`, and if `$SCHEMA$.pg_cron_available()` is true also runs the owner-scoped `cron.unschedule(jobid)` statement.
- Reversible `v08_down.sql`: drops `unschedule_cron(text, text)`, `schedule_cron(text, text, jsonb, text, text)`, `pg_cron_available()`, and table `cron_schedules` (`IF EXISTS`).

- [ ] **Step 1: Write failing unit and upgrade migration tests**
  - `test/pgflow/migrations/versions/v08_test.exs` (`async: true`):
    - Asserts `PgFlow.HelpersMigration.current_version() == 8`.
    - Verifies `v08_up.sql` statement count separated by `\n\n--SPLIT--\n\n`, presence of `SET search_path = ''` on all functions, no `SECURITY DEFINER`, and reversible `v08_down.sql` dropping all V08 objects.
  - `test/pgflow/upstream/helpers_v08_upgrade_test.exs` (`@moduletag :migration`):
    - Upgrades from V07 to V08 and rolls back V08 → V07 cleanly without affecting existing flows/runs.
    - Tests `pgflow.pg_cron_available()` returns `true` on `pgflow_test` (where `pg_cron` is configured).
    - Tests `pgflow.schedule_cron('v08_test', '0 * * * *', '{"a":1}'::jsonb, 'Etc/UTC', 'elixir')` inserts a row with `active = true`, `next_run_at = NULL`; re-running with same expression preserves a manually set `next_run_at`; changing expression or timezone resets `next_run_at` to `NULL`.
    - Tests `pgflow.schedule_cron('v08_pg', '0 * * * *', '{"k":"v"}'::jsonb, 'Etc/UTC', 'pg_cron')` creates the `pgflow:v08_pg` entry in `cron.job` (and works even when input JSON contains `'$$'` or single quotes).
    - Tests `pgflow.unschedule_cron` for `'elixir'`, `'pg_cron'` (owner-scoped), and `'auto'` (cleans both).
    - Tests invalid slug and invalid backend raise Postgres exceptions.

- [ ] **Step 2: Run tests to verify they fail**
  - Run: `mix test test/pgflow/migrations/versions/v08_test.exs`
  - Expected: FAIL (`HelpersMigration.current_version()` is 7; `v08_up.sql` missing).

- [ ] **Step 3: Implement V08 migration files, `HelpersMigration`, and `reset_db()` update**
  - Write `priv/pgflow_helpers/sql/versions/v08/v08_up.sql` and `v08_down.sql`.
  - Create `lib/pgflow/migrations/versions/v08.ex` using `EctoEvolver.Version` (`version: "08"`, `sql_path: "pgflow_helpers/sql/versions"`).
  - Register `PgFlow.Migrations.Versions.V08` in `lib/pgflow/helpers_migration.ex`.
  - Update `test/support/db/test_helpers.sql` (`reset_db()` clears `pgflow.cron_schedules` safely).
  - Update existing version-7 assertions listed in **Files** above.

- [ ] **Step 4: Run tests to verify they pass**
  - Run: `mix test test/pgflow/migrations/versions/v07_test.exs test/pgflow/migrations/versions/v08_test.exs test/pgflow_test.exs test/mix/tasks/pgflow.setup_test.exs test/mix/tasks/pgflow.gen.helpers_migration_test.exs`
  - Run (with DB reset to V08): `PGFLOW_REQUIRE_DB=1 mix test test/pgflow/upstream/helpers_v08_upgrade_test.exs`
  - Expected: PASS.

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `feat: Add helpers V08 migration with cron_schedules table and portable cron SQL helpers`

---

### Task 2: `PgFlow.Cron.Expression` and `PgFlow.Cron.Backend`

**Files:**
- Create: `lib/pgflow/cron/expression.ex`
- Create: `lib/pgflow/cron/backend.ex`
- Create: `lib/pgflow/schema/cron_schedule.ex` (Ecto schema for `pgflow.cron_schedules`)
- Modify: `lib/pgflow/definitions.ex` (delegate `calculate_next_run` to `PgFlow.Cron.Expression` to avoid duplication)
- Test: `test/pgflow/cron/expression_test.exs` (`async: true`)
- Test: `test/pgflow/cron/backend_test.exs` (`@moduletag :integration`)

**Interfaces:**
- `PgFlow.Cron.Expression`:
  - `next_run_at(expression :: String.t() | nil, time_zone :: String.t() | nil, now :: DateTime.t() \\ DateTime.utc_now()) :: {:ok, DateTime.t()} | {:error, :invalid_expression | :reboot_unsupported | :invalid_timezone | :no_next_run}`
  - `next_run_at_or_nil(expression, time_zone, now \\ DateTime.utc_now()) :: DateTime.t() | nil` (drop-in for `PgFlow.Definitions`)
  - `normalize_time_zone(String.t()) :: String.t()` (`"GMT"` / `"UTC"` → `"Etc/UTC"`)
  - Strictly computes the next instant **after** `now`: shifts `now` to `time_zone` via `Calendar.get_time_zone_database()`, advances by at least 1 minute boundary (using `Crontab.Scheduler.get_next_run_date/2` with `NaiveDateTime` truncated/bumped past the current minute so firing at `12:00:00` never returns `12:00:00` again!), and shifts the result back to `"Etc/UTC"`.
  - Handles DST transitions explicitly (handles `{:ambiguous, first, _second}` and `{:gap, _just_before, just_after}` safely instead of crashing).
- `PgFlow.Cron.Backend`:
  - `@type configured :: :auto | :pg_cron | :elixir | :disabled`
  - `@type resolved :: :pg_cron | :elixir | :disabled`
  - `probe(repo :: module()) :: {:ok, :pg_cron | :elixir} | {:error, term()}` — queries `SELECT pgflow.pg_cron_available()` (with fallback SQL query if helpers V08 isn't present yet, returning `{:error, reason}` on connection errors).
  - `resolve(repo :: module(), configured \\ :auto) :: {:ok, resolved()} | {:error, term()}` — returns explicit `:pg_cron` / `:elixir` / `:disabled` directly; for `:auto`, reads `:persistent_term.get({PgFlow, :cron_backend, repo}, nil)` first and probes on miss.
  - `put_cached(repo :: module(), resolved()) :: :ok` / `get_cached(repo :: module()) :: resolved() | nil` / `clear_cached(repo :: module()) :: :ok`.
  - `pg_cron_jobs_present?(repo :: module()) :: {:ok, boolean()} | {:error, term()}` — used for split-brain detection (checks whether `pg_cron` is available and `cron.job` has any active `pgflow:%` entries).
- `PgFlow.Schema.CronSchedule`:
  - `@schema_prefix "pgflow"`, `@primary_key {:flow_slug, :string, autogenerate: false}`, schema `"cron_schedules"` with fields `:cron_expression`, `:input` (`PgFlow.Type.Json` / `:map`), `:timezone`, `:active`, `:next_run_at`, `:last_run_at`, `:last_run_id`, `:inserted_at`, `:updated_at`.

- [ ] **Step 1: Write failing tests**
  - `test/pgflow/cron/expression_test.exs` (`async: true`):
    - Computes next UTC run strictly after `now` even when `now` is exact on-the-minute (e.g., `~U[2026-12-15 12:00:00Z]` with `"0 * * * *"` returns `~U[2026-12-15 13:00:00Z]`, NOT `12:00:00Z`).
    - Handles `"*/15 * * * *"`, `"@hourly"`, `"@daily"`, `"GMT"` / `"UTC"` normalization, and non-UTC IANA zones using `PgFlow.Test.FixedTimeZoneDatabase`.
    - Returns `{:error, :reboot_unsupported}` for `"@reboot"`, `{:error, :invalid_expression}` for `"not-a-cron"`, and `{:error, :invalid_timezone}` when timezone cannot be resolved under `Calendar.UTCOnlyTimeZoneDatabase`.
  - `test/pgflow/cron/backend_test.exs` (`@moduletag :integration`):
    - Snapshots and restores `{PgFlow, :cron_backend, TestRepo}` in `on_exit`.
    - `probe(TestRepo)` returns `{:ok, :pg_cron}` on `pgflow_test`.
    - `resolve(TestRepo, :elixir)` returns `{:ok, :elixir}` without probing; `:disabled` returns `{:ok, :disabled}`.
    - `put_cached(TestRepo, :elixir)` causes `resolve(TestRepo, :auto)` to return `{:ok, :elixir}` without re-probing; `clear_cached` resets it.
    - When `pg_cron` is simulated unavailable (e.g. a restricted test role with `REVOKE USAGE ON SCHEMA cron`, or testing against a DB without `pg_cron`), `probe/1` returns `{:ok, :elixir}`.

- [ ] **Step 2: Run tests to verify they fail**
  - Run: `mix test test/pgflow/cron/expression_test.exs test/pgflow/cron/backend_test.exs`
  - Expected: FAIL (modules undefined).

- [ ] **Step 3: Implement `Expression`, `Backend`, and `CronSchedule` schema; refactor `Definitions.calculate_next_run/2`**
  - Implement `lib/pgflow/cron/expression.ex`, `lib/pgflow/cron/backend.ex`, and `lib/pgflow/schema/cron_schedule.ex`.
  - Update `lib/pgflow/definitions.ex` to call `PgFlow.Cron.Expression.next_run_at_or_nil/2` and `normalize_time_zone/1`.

- [ ] **Step 4: Run tests to verify they pass**
  - Run: `mix test test/pgflow/cron/expression_test.exs test/pgflow/cron/backend_test.exs test/pgflow/definitions_test.exs`
  - Expected: PASS.

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `feat: Add PgFlow.Cron.Expression, Backend probe, and CronSchedule schema`

---

### Task 3: Configuration & Supervision Wiring (`PgFlow.Config`, `PgFlow.Supervisor`)

**Files:**
- Modify: `lib/pgflow/config.ex` (add `:cron_backend`, `:cron_poll_interval`, `:cron_timezone` to `@schema`, `@moduledoc`, and `validate_intervals!/1`)
- Modify: `lib/pgflow/supervisor.ex` (conditionally start `PgFlow.Cron.Scheduler` when `cron_backend in [:auto, :elixir]`; store `:disabled` / `:pg_cron` in `Backend` cache when explicitly configured)
- Modify: `lib/pgflow/telemetry.ex` (document and register `[:pgflow, :cron, :triggered]` and `[:pgflow, :cron, :error]` in `attach_default_logger/0` and `handle_event/4`)
- Test: `test/pgflow/config_test.exs` (new `describe "cron options"` block)

**Interfaces:**
- New `PgFlow.Config` options:
  - `cron_backend`: `{:in, [:auto, :pg_cron, :elixir, :disabled]}`, default `:auto`
  - `cron_poll_interval`: `:pos_integer`, default `15_000`, max `300_000` (5 minutes — validated in `validate_intervals!/1`)
  - `cron_timezone`: `:string`, default `"Etc/UTC"` (validated non-empty string)
- `PgFlow.Supervisor`:
  - Starts `{PgFlow.Cron.Scheduler, config}` after `StalledTaskRecovery` (before `FlowStarter`, or alongside `StalledTaskRecovery`) when `cron_backend in [:auto, :elixir]`.
  - When `cron_backend in [:pg_cron, :disabled]`, caches that explicit choice via `PgFlow.Cron.Backend.put_cached(repo, cron_backend)` and omits `PgFlow.Cron.Scheduler` from the supervision tree.
  - Note: read with `Keyword.get(config, :cron_backend, :auto)` so tests starting `Supervisor` or `Scheduler` directly remain safe.
- Telemetry events:
  - `[:pgflow, :cron, :triggered]` — measurements: `%{system_time: integer()}`, metadata: `%{flow_slug: String.t(), run_id: String.t(), cron_expression: String.t(), scheduled_for: DateTime.t(), next_run_at: DateTime.t()}`
  - `[:pgflow, :cron, :error]` — measurements: `%{system_time: integer()}`, metadata: `%{flow_slug: String.t(), reason: term()}`

- [ ] **Step 1: Write failing config tests**
  - Add tests to `test/pgflow/config_test.exs`:
    - Defaults: `cron_backend: :auto`, `cron_poll_interval: 15_000`, `cron_timezone: "Etc/UTC"`.
    - Accepts all valid `:cron_backend` atoms (`:auto`, `:pg_cron`, `:elixir`, `:disabled`).
    - Rejects unknown `:cron_backend` (e.g. `:oban`), `cron_poll_interval: 0`, `cron_poll_interval: 300_001`, and empty `cron_timezone: ""`.

- [ ] **Step 2: Run config tests to verify they fail**
  - Run: `mix test test/pgflow/config_test.exs`
  - Expected: FAIL (unknown options).

- [ ] **Step 3: Implement config options and telemetry events**
  - Update `lib/pgflow/config.ex` and `lib/pgflow/telemetry.ex`.
  - Note: wire `PgFlow.Supervisor` to `PgFlow.Cron.Scheduler` at the end of Task 4 once `Scheduler` exists (or create a minimal stub in Task 4). Keeping Task 3 purely config + telemetry keeps compilation green between tasks.

- [ ] **Step 4: Run tests to verify they pass**
  - Run: `mix test test/pgflow/config_test.exs test/pgflow/telemetry_test.exs`
  - Expected: PASS.

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `feat: Add cron_backend, cron_poll_interval, and cron_timezone config options`

---

### Task 4: Supervised OTP Cron Scheduler (`PgFlow.Cron.Scheduler`) & Supervisor Integration

**Files:**
- Create: `lib/pgflow/cron/scheduler.ex`
- Modify: `lib/pgflow/supervisor.ex` (start `PgFlow.Cron.Scheduler` child when `cron_backend in [:auto, :elixir]`; cache explicit `:pg_cron`/`:disabled`)
- Modify: `lib/pgflow/client.ex` (extract or expose shared post-start telemetry helper `emit_run_started/4` so `Scheduler` emits the exact same `[:pgflow, :run, :started]`, `[:pgflow, :step, :skipped]`, and synchronous completion/failure events as `Client.start_flow/2` without duplicating `emit_post_start/4`)
- Test: `test/pgflow/cron/scheduler_test.exs` (`@moduletag :integration`)

**Interfaces & State Machine:**
- `PgFlow.Cron.Scheduler`:
  - `start_link(keyword()) :: GenServer.on_start()` (accepts optional `:name`, defaulting to `__MODULE__`, so tests can spawn multiple isolated scheduler instances concurrently!)
  - `status(GenServer.server() \\ __MODULE__) :: %{configured_backend: atom(), resolved_backend: atom() | nil, state: :resolving | :active | :idle}`
  - `tick(GenServer.server() \\ __MODULE__) :: {:ok, non_neg_integer()} | {:error, term()}` (synchronous operational/test poke)
  - `run_due(repo :: module(), opts \\ []) :: {:ok, %{initialized: non_neg_integer(), triggered: non_neg_integer(), skipped: non_neg_integer(), next_due_at: DateTime.t() | nil}} | {:error, term()}`
    - Options: `:now` (`DateTime.t()`, default Postgres `now()`), `:batch_limit` (default `50`), `:skip_unschedulable` (`%{slug => updated_at}`, default `%{}`).
- **Boot lifecycle (`init/1` + `handle_continue(:resolve_backend, state)`):**
  1. Never blocks `Supervisor.init/1` on DB calls.
  2. Resolves backend via `PgFlow.Cron.Backend.resolve(repo, configured_backend)` (for `:auto`, calls `Backend.probe/1` directly on boot rather than trusting a stale cache).
  3. On transient DB error: retries with exponential backoff (1s → 30s cap + jitter), same pattern as `FlowStarter`.
  4. On `{:ok, :pg_cron}`: calls `Backend.put_cached(repo, :pg_cron)`, logs info `"PgFlow.Cron.Scheduler resolved backend :pg_cron; OTP scheduler idle"`, sets `state: :idle` with no recurring timer.
  5. On `{:ok, :elixir}`: calls `Backend.put_cached(repo, :elixir)`, checks `Backend.pg_cron_jobs_present?(repo)` and logs a clear split-brain warning if active `pgflow:*` jobs also exist in `cron.job`, sets `state: :active`, and runs the first sweep.
  6. On `terminate/2`: clears cached backend only if it's the default named scheduler? No — keep cache across brief crash restarts; `WorkerSupervisor` does the same with `{PgFlow, :repo}`.
- **Two-phase sweep inside `run_due/2`:**
  1. **Initialize unscheduled rows (`next_run_at IS NULL`):**
     - Fetches active rows with `next_run_at IS NULL` (skipping any `{slug, updated_at}` already recorded as unschedulable), locks each row with `FOR UPDATE SKIP LOCKED`, computes `next_run_at = Expression.next_run_at(expr, tz, db_now)`, and sets `next_run_at` without firing.
     - If `Expression.next_run_at/3` returns an error (e.g. `@reboot`, invalid expression, unresolvable timezone), logs a warning once and records `%{slug => updated_at}` so it is not re-logged or re-polled until the row's `updated_at` changes.
  2. **Claim & trigger due rows (`active = true AND next_run_at <= db_now`):**
     - Loops up to `batch_limit` times (default `50`), each iteration in its own short `repo.transaction/1`:
       - `SELECT flow_slug, cron_expression, input, timezone, next_run_at FROM pgflow.cron_schedules WHERE active = true AND next_run_at <= $1 ORDER BY next_run_at ASC FOR UPDATE SKIP LOCKED LIMIT 1`
       - If no row: stops loop.
       - Computes `new_next_run_at` strictly after `db_now`.
       - Calls `Flows.start_flow_with_run(repo, flow_slug, input)`:
         - `{:ok, run_id, run_snapshot}`: updates `next_run_at = new_next_run_at`, `last_run_at = db_now`, `last_run_id = run_id`, `updated_at = now()`, commits, and **after commit** emits `[:pgflow, :run, :started]`, post-start telemetry (`Client.emit_post_start_events/4`), and `[:pgflow, :cron, :triggered]`.
         - `{:error, {:flow_not_compiled, _}}`: logs warning, still updates `next_run_at = new_next_run_at` so a missing definition cannot tight-loop, commits, and emits `[:pgflow, :cron, :error]`.
         - Any other `{:error, reason}`: rolls back transaction (leaving `next_run_at` unchanged for retry), logs warning, emits `[:pgflow, :cron, :error]`.
  3. **Compute next wake-up delay:**
     - Queries `SELECT MIN(next_run_at) FROM pgflow.cron_schedules WHERE active = true AND next_run_at IS NOT NULL`.
     - Sleeps `min(max(0, diff_ms(earliest, db_now)) + jitter_ms(0..500), cron_poll_interval)` (if `earliest` is `nil`, sleeps `cron_poll_interval`).
     - Uses timer ref + generation counter (matching `FlowStarter`) so overlapping ticks never stack timers.
  4. **Catch-all `handle_info/2`** logs debug and returns `{:noreply, state}`.

- [ ] **Step 1: Write failing tests in `test/pgflow/cron/scheduler_test.exs`**
  - Setup: `Sandbox.mode(TestRepo, :auto)`, `reset_db()`, snapshot/restore persistent terms.
  - `"initializes next_run_at for newly inserted SQL rows without firing retroactively"`: insert via `SELECT pgflow.schedule_cron('sched_init', '0 * * * *', '{}'::jsonb, 'Etc/UTC', 'elixir')`; run `Scheduler.run_due(TestRepo, now: ~U[2026-12-15 12:00:00Z])`; assert `initialized == 1`, `triggered == 0`, zero runs in `pgflow.runs`, and `next_run_at == ~U[2026-12-15 13:00:00Z]`.
  - `"triggers due schedule, starts flow run with configured input, updates last_run_at/last_run_id, and advances next_run_at"`: compile flow, schedule with input `%{"source" => "elixir_cron"}`, set `next_run_at` to `12:00:00Z`, call `run_due(TestRepo, now: ~U[2026-12-15 12:00:05Z])`; assert `triggered == 1`, 1 run exists with matching input, `last_run_id` matches run UUID, `next_run_at == ~U[2026-12-15 13:00:00Z]`, and `[:pgflow, :run, :started]` + `[:pgflow, :cron, :triggered]` telemetry events fired.
  - `"does not fire inactive schedules"`: `active = false` with past `next_run_at` triggers 0 runs.
  - `"fires overdue schedule at most once and jumps past downtime (no catch-up storm)"`: `next_run_at` 5 hours in the past with `"0 * * * *"` triggers 1 run and sets `next_run_at` to the next future hour.
  - `"concurrent schedulers fire a due schedule exactly once (FOR UPDATE SKIP LOCKED)"`: spawn 5 barrier-synchronized `Task.async` callers invoking `Scheduler.run_due(TestRepo, now: ...)` against 1 due schedule; assert total `triggered == 1` across all 5 tasks and exactly 1 row in `pgflow.runs`.
  - `"advances next_run_at and logs error when flow is not compiled"`: uncompiled slug does not crash or re-trigger on an immediate second `run_due` at the same timestamp.
  - `"handles @reboot and invalid expressions gracefully without crashing or tight-looping"`: records skipped and leaves `next_run_at` `nil`.
  - `"GenServer stays idle when cron_backend: :auto resolves to :pg_cron"` and `"GenServer becomes active when cron_backend: :elixir"`: start supervised `Scheduler` with custom `:name`, sync with `:sys.get_state/1`, assert `Scheduler.status(pid)`.
  - `"ignores stray messages in handle_info without crashing"`: `send(pid, :unexpected)` followed by `:sys.get_state(pid)`.
  - `"PgFlow.Supervisor starts Scheduler for :auto/:elixir and omits it for :pg_cron/:disabled"`.

- [ ] **Step 2: Run tests to verify they fail**
  - Run: `mix test test/pgflow/cron/scheduler_test.exs`
  - Expected: FAIL (`PgFlow.Cron.Scheduler` undefined).

- [ ] **Step 3: Implement `PgFlow.Cron.Scheduler`, share post-start telemetry in `Client`, and wire `PgFlow.Supervisor`**
  - Implement `lib/pgflow/cron/scheduler.ex`.
  - Expose `@doc false` `PgFlow.Client.emit_run_started/4` (or `PgFlow.Telemetry.emit_post_start/4`) and use it from both `Client.start_flow/2` and `Scheduler`.
  - Wire `PgFlow.Supervisor.init/1` to conditionally start `PgFlow.Cron.Scheduler` and cache explicit `:pg_cron`/`:disabled`.

- [ ] **Step 4: Run tests to verify they pass**
  - Run: `mix test test/pgflow/cron/scheduler_test.exs test/pgflow/client_test.exs`
  - Expected: PASS.

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `feat: Add supervised PgFlow.Cron.Scheduler with SKIP LOCKED single-fire guarantees`

---

### Task 5: `PgFlow.Definitions` Dual-Backend Cron Reads & Management API

**Files:**
- Modify: `lib/pgflow/definitions.ex`
- Modify: `lib/pgflow/cron_summary.ex` (no breaking struct field changes; keep `@fields` intact so all existing callers and Dashboard templates keep working unchanged)
- Test: `test/pgflow/definitions_test.exs` (add `describe "elixir cron backend"` covering all functions with `backend: :elixir` and cached `:elixir` resolution, while keeping all existing `pg_cron` tests green)

**Interfaces:**
- Existing read functions gain optional `:backend` option (`:auto | :pg_cron | :elixir | :disabled`, default `:auto`, resolved via `PgFlow.Cron.Backend.resolve(repo, backend)`):
  - `get_cron(repo, flow_slug, opts \\ []) :: {:ok, CronSummary.t()} | {:error, :not_found | :cron_disabled | term()}`
  - `list_crons(repo, opts \\ []) :: {:ok, [CronSummary.t()]} | {:error, term()}` (supports `:cursor`, `:limit`, `:backend`)
  - `count_crons(repo, opts \\ []) :: {:ok, non_neg_integer()} | {:error, term()}`
  - When resolved backend is `:disabled`: `count_crons` returns `{:ok, 0}`, `list_crons` returns `{:ok, []}`, `get_cron` returns `{:error, :not_found}` (clean read semantics for dashboards).
  - When resolved backend is `:elixir`:
    - Joins `pgflow.flows` with `pgflow.cron_schedules` on `flow.flow_slug = sched.flow_slug`.
    - Uses each schedule's own `sched.timezone` (instead of DB-wide `cron.timezone`) when computing `next_run_at` via `PgFlow.Cron.Expression.next_run_at_or_nil/2` (or returns stored `sched.next_run_at` when fresh, or recomputes deterministically if `next_run_at` is `nil` so newly migrated rows immediately show `next_run_at` in the dashboard!).
    - Preserves identical 24h statistics, `last_run_at` / `last_run_status`, and cursor pagination by `flow_slug`.
- Management functions:
  - `schedule(repo, flow_slug, cron_expression, opts \\ []) :: {:ok, :pg_cron | :elixir} | {:error, :invalid_flow_slug | :invalid_cron_expression | :invalid_input | :invalid_timezone | :cron_disabled | term()}`
    - Options: `:input` (map, default `%{}`), `:timezone` (string, default `"Etc/UTC"`), `:backend` (`:auto | :pg_cron | :elixir`, default `:auto`), `:active` (boolean, default `true`).
    - Validates slug (`Helpers.cast_flow_slug` + `Flows.validate_slug`), validates `cron_expression` via `Crontab.CronExpression.Parser.parse/1`, validates `input` is a map.
    - Delegates to `SELECT pgflow.schedule_cron($1, $2, $3::jsonb, $4, $5)` (and sets `next_run_at` eagerly when `:elixir`, plus applies `active: false` if requested).
  - `unschedule(repo, flow_slug, opts \\ []) :: :ok | {:error, :invalid_flow_slug | :not_owned | term()}`
    - Backwards-compatible `unschedule/2` delegates to `unschedule(repo, flow_slug, [])`.
    - When resolved backend is `:pg_cron`: keeps the exact existing owner-scoped `cron.unschedule(jobid)` + `ensure_no_foreign_schedule/2` logic (`:not_owned` preserved).
    - When resolved backend is `:elixir`: deletes from `pgflow.cron_schedules WHERE flow_slug = $1` (idempotent no-op when absent; removes dangling schedules).
  - `set_cron_active(repo, flow_slug, active?, opts \\ []) :: :ok | {:error, :invalid_flow_slug | :not_found | :not_owned | term()}`
    - Toggles `active` on `cron.job` (owner-scoped) or `pgflow.cron_schedules` (when re-enabling on `:elixir`, resets `next_run_at` to the next future slot so pausing for hours never triggers a catch-up run on resume!).

- [ ] **Step 1: Write failing tests in `test/pgflow/definitions_test.exs`**
  - `schedule/4`, `get_cron/3`, `list_crons/2`, `count_crons/2`, `set_cron_active/4`, and `unschedule/3` with `backend: :elixir`:
    - Returns `%CronSummary{}` with per-schedule `timezone` reflected in `next_run_at`, 24h stats, `last_run_at`, and `last_run_status`.
    - Cursor pagination (`cursor:` and `limit:`) works deterministically.
    - `set_cron_active(TestRepo, slug, false, backend: :elixir)` marks inactive; re-enabling recomputes future `next_run_at`.
    - `unschedule` removes present and dangling schedules idempotently.
    - Rejects invalid slugs, invalid cron expressions, and non-map inputs.
    - Respects cached `{PgFlow, :cron_backend, TestRepo}` when `:backend` opt is omitted (`:auto`).
    - Returns empty list / `0` / `:not_found` cleanly when `backend: :disabled`.

- [ ] **Step 2: Run tests to verify they fail**
  - Run: `mix test test/pgflow/definitions_test.exs`
  - Expected: FAIL (new functions/arities undefined).

- [ ] **Step 3: Implement dual-backend routing in `lib/pgflow/definitions.ex`**
  - Keep existing `pg_cron` path semantics 100% intact.
  - Add `:elixir` and `:disabled` paths and new `schedule/4` / `set_cron_active/4` functions.

- [ ] **Step 4: Run tests to verify they pass**
  - Run: `mix test test/pgflow/definitions_test.exs`
  - Expected: PASS (both existing `pg_cron` tests and new `:elixir` tests).

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `feat: Support dual pg_cron and Elixir cron backends in PgFlow.Definitions`

---

### Task 6: Portable Default SQL in `FlowCompiler`, `JobCompiler`, and Migration Generators

**Files:**
- Modify: `lib/pgflow/flow_compiler.ex`
- Modify: `lib/pgflow/job_compiler.ex`
- Modify: `lib/mix/tasks/pgflow.gen.flow_migration.ex`
- Modify: `lib/mix/tasks/pgflow.gen.job_migration.ex`
- Modify: `lib/mix/tasks/pgflow.helpers.ex` (if needed for formatting/escaping)
- Test: `test/pgflow/flow_compiler_test.exs`
- Test: `test/pgflow/job_compiler_test.exs`
- Test: `test/mix/tasks/pgflow.gen.flow_migration_test.exs`
- Test: `test/mix/tasks/pgflow.gen.job_migration_test.exs`

**Interfaces:**
- `PgFlow.FlowCompiler`:
  - `compile(definition, opts \\ [])` accepts:
    - `include_cron?: boolean()` (default `true`)
    - `cron_backend: :auto | :pg_cron | :elixir` (default `:auto`)
    - `cron_timezone: String.t()` (default `"Etc/UTC"`)
  - `cron_schedule_sql(slug, expression, input, opts \\ [])`:
    - Default (`cron_backend: :auto`):
      `SELECT pgflow.schedule_cron('my_flow', '0 * * * *', '{}'::jsonb, 'Etc/UTC', 'auto')`
    - `cron_backend: :elixir`:
      `SELECT pgflow.schedule_cron('my_flow', '0 * * * *', '{}'::jsonb, 'Etc/UTC', 'elixir')`
    - `cron_backend: :pg_cron`:
      `SELECT cron.schedule('pgflow:my_flow', '0 * * * *', $$SELECT pgflow.start_flow('my_flow', '{}'::jsonb)$$)` (preserves exact legacy SQL when explicitly requested).
  - `cron_unschedule_sql(slug, opts \\ [])`:
    - Default (`cron_backend: :auto`):
      `SELECT pgflow.unschedule_cron('my_flow', 'auto')`
    - `cron_backend: :elixir`:
      `SELECT pgflow.unschedule_cron('my_flow', 'elixir')`
    - `cron_backend: :pg_cron`:
      `SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname = 'pgflow:my_flow' AND username = CURRENT_USER`
- `PgFlow.JobCompiler`:
  - Forwards `opts` (`include_cron?`, `cron_backend`, `cron_timezone`) to `FlowCompiler.compile/2` and adds `cron_unschedule_sql/2` delegation.
- `mix pgflow.gen.flow_migration` & `mix pgflow.gen.job_migration`:
  - Add `--cron-backend` (`auto` | `pg_cron` | `elixir`, default `auto`) and `--cron-timezone` (default `Etc/UTC`) CLI switches.
  - Raise a clear `Mix.Error` on invalid `--cron-backend` values.
  - Default generated migrations now emit `SELECT pgflow.schedule_cron(...)` in `up/0` and `SELECT pgflow.unschedule_cron(...)` in `down/0`, so a single generated migration works on both `pg_cron` and non-`pg_cron` Postgres databases.

- [ ] **Step 1: Write/update failing tests**
  - `test/pgflow/flow_compiler_test.exs`:
    - Update default cron SQL tests to expect `SELECT pgflow.schedule_cron(..., 'auto')` and `SELECT pgflow.unschedule_cron(..., 'auto')`.
    - Add tests for `cron_backend: :elixir`, `cron_backend: :pg_cron` (legacy `cron.schedule` / owner-scoped `cron.unschedule`), custom `cron_timezone:`, single-quote escaping, and invalid `cron_backend` raising `ArgumentError`.
  - `test/pgflow/job_compiler_test.exs`:
    - Verify `cron_backend` and `cron_timezone` pass through to `FlowCompiler`.
  - `test/mix/tasks/pgflow.gen.flow_migration_test.exs` & `test/mix/tasks/pgflow.gen.job_migration_test.exs`:
    - Verify default generated up/down uses `pgflow.schedule_cron` / `pgflow.unschedule_cron` with `'auto'`.
    - Verify `--cron-backend pg_cron` emits raw `cron.schedule` / owner-scoped `cron.unschedule`.
    - Verify `--cron-backend elixir --cron-timezone America/New_York` emits `'America/New_York', 'elixir'`.
    - Verify invalid `--cron-backend bogus` raises `Mix.Error`.

- [ ] **Step 2: Run tests to verify they fail**
  - Run: `mix test test/pgflow/flow_compiler_test.exs test/pgflow/job_compiler_test.exs test/mix/tasks/pgflow.gen.flow_migration_test.exs test/mix/tasks/pgflow.gen.job_migration_test.exs`
  - Expected: FAIL.

- [ ] **Step 3: Implement compiler and generator changes**
  - Update `lib/pgflow/flow_compiler.ex`, `lib/pgflow/job_compiler.ex`, `lib/mix/tasks/pgflow.gen.flow_migration.ex`, and `lib/mix/tasks/pgflow.gen.job_migration.ex`.

- [ ] **Step 4: Run tests to verify they pass**
  - Run: `mix test test/pgflow/flow_compiler_test.exs test/pgflow/job_compiler_test.exs test/mix/tasks/pgflow.gen.flow_migration_test.exs test/mix/tasks/pgflow.gen.job_migration_test.exs`
  - Expected: PASS.

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `feat: Emit portable pgflow.schedule_cron SQL by default in compilers and migration generators`

---

### Task 7: Dashboard Hardening (`CronsLive.Index` and `CronsLive.Show`)

**Files:**
- Modify: `lib/pgflow_dashboard/live/crons_live/index.ex`
- Modify: `lib/pgflow_dashboard/live/crons_live/show.ex`
- Test: `test/pgflow_dashboard/live/crons_live_test.exs` (new LiveView test or unit test verifying error resilience and Elixir-backend rendering)

**Interfaces & Behavior:**
- `PgFlowDashboard.Live.CronsLive.Index`:
  - Replace bare `{:ok, total_count} = Definitions.count_crons(...)` and `{:ok, crons} = Definitions.list_crons(...)` pattern matches in `load_crons/1`, `refresh_crons/1`, `update_crons/2`, and `handle_event("load_more", ...)` with explicit `{:ok, ...}` / `{:error, reason}` handling.
  - On error (e.g. `cron` table unavailable or DB error), assign `:cron_error` (non-nil message), render an empty/error banner instead of crashing the LiveView process, and keep refresh running so it recovers automatically.
  - Display the resolved cron backend badge/subtitle (e.g. `pg_cron` vs `elixir`) when available so operators can immediately see which scheduler is active.
- `PgFlowDashboard.Live.CronsLive.Show`:
  - Already handles `{:error, _}` by redirecting to `/crons`; verify it renders Elixir-backed `CronSummary` structs identically.

- [ ] **Step 1: Write failing tests**
  - Create `test/pgflow_dashboard/live/crons_live_test.exs` testing `CronsLive.Index` when `Definitions` returns Elixir-backed crons and when `Definitions.count_crons` returns `{:error, _}` (asserting no MatchError crash and graceful UI state).

- [ ] **Step 2: Run tests to verify they fail**
  - Run: `mix test test/pgflow_dashboard/live/crons_live_test.exs`
  - Expected: FAIL.

- [ ] **Step 3: Harden `CronsLive.Index` (and verify `CronsLive.Show`)**
  - Update `lib/pgflow_dashboard/live/crons_live/index.ex`.

- [ ] **Step 4: Run tests to verify they pass**
  - Run: `mix test test/pgflow_dashboard/live/crons_live_test.exs test/pgflow_dashboard/live/cron_presentation_test.exs`
  - Expected: PASS.

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `fix: Handle cron backend errors gracefully and show backend in CronsLive`

---

### Task 8: `SchemaCheck`, Upstream Compatibility Manifest, and Documentation

**Files:**
- Modify: `lib/pgflow/schema_check.ex`:
  - Add V08 check (`check_cron_helpers/1`) verifying `pgflow.cron_schedules` table and `pgflow.pg_cron_available()`, `pgflow.schedule_cron(text,text,jsonb,text,text)`, `pgflow.unschedule_cron(text,text)` exist.
  - Add split-brain advisory check in `warnings/2`: warn if **both** `pgflow.cron_schedules` and `cron.job` contain active schedules for the same `flow_slug` (could double-fire if someone switches backends without unscheduling).
- Modify: `test/support/upstream/manifest.json`:
  - Bump `target.helpers_version` from `7` to `8`.
  - Add `cron_schedules` columns to `harness.catalog_overlays.extra_columns` and `extra_type_attributes`.
  - Add `"pg_cron_available"`, `"schedule_cron"`, and `"unschedule_cron"` to `harness.catalog_overlays.extra_functions`.
- Modify: `test/pgflow/upstream/harness_reporting_test.exs` (update `{3, 7}` → `{3, 8}`).
- Modify: `test/mix/tasks/pgflow.check_schema_test.exs` (add tests for V08 cron helpers check and split-brain advisory warning).
- Modify docs:
  - `README.md` (document Elixir cron fallback, `cron_backend: :auto | :pg_cron | :elixir | :disabled`, `--no-cron` now supporting full recurring cron via Elixir fallback, and `PgFlow.Definitions.schedule/4` / `unschedule/3`).
  - `docs/UPSTREAM_COMPATIBILITY.md` (document helpers V08, `cron_schedules`, and the three new helper RPC functions in the Elixir overlays table).
  - `lib/mix/tasks/pgflow.gen.postgres_extensions_migration.ex` (update `--no-cron` moduledoc/comment to note that cron scheduling automatically falls back to the Elixir scheduler instead of becoming unavailable).

- [ ] **Step 1: Write failing schema check and manifest tests**
  - Add assertions to `test/mix/tasks/pgflow.check_schema_test.exs` for missing V08 cron helpers and for the split-brain warning when the same slug is active in both `cron.job` and `pgflow.cron_schedules`.
  - Update `test/pgflow/upstream/harness_reporting_test.exs` to expect `{3, 8}`.

- [ ] **Step 2: Run tests to verify they fail**
  - Run: `mix test test/mix/tasks/pgflow.check_schema_test.exs test/pgflow/upstream/harness_reporting_test.exs`
  - Expected: FAIL.

- [ ] **Step 3: Implement `SchemaCheck` checks, manifest updates, and documentation**
  - Update `lib/pgflow/schema_check.ex`, `test/support/upstream/manifest.json`, `README.md`, `docs/UPSTREAM_COMPATIBILITY.md`, and `lib/mix/tasks/pgflow.gen.postgres_extensions_migration.ex`.

- [ ] **Step 4: Run full test suite and quality gates**
  - Run: `mix quality`
  - Run: `mix test`
  - Run: `PGFLOW_REQUIRE_DB=1 mix test --only migration`
  - Expected: All suites and quality checks pass with zero warnings.

- [ ] **Step 5: Leave changes uncommitted**
  - Suggested commit message: `docs: Update SchemaCheck, upstream manifest, and docs for Elixir cron fallback (helpers V08)`
