defmodule PgFlow.Cron.Backend do
  @moduledoc """
  Cron backend detection, resolution, and `:persistent_term` caching.

  Probes PostgreSQL to determine whether `pg_cron` is usable in the current
  database (extension installed, `cron.database_name = current_database()`,
  schema `cron` exists, and the current role holds `USAGE` on schema `cron`),
  falling back to the Elixir scheduler (`:elixir`) when `pg_cron` is not usable.
  """

  @type configured :: :auto | :pg_cron | :elixir | :disabled
  @type resolved :: :pg_cron | :elixir | :disabled

  @pg_cron_available_sql "SELECT pgflow.pg_cron_available()"

  @pg_cron_available_exists_sql """
  SELECT pg_catalog.to_regprocedure('pgflow.pg_cron_available()') IS NOT NULL
  """

  @pg_cron_available_fallback_sql """
  SELECT
    EXISTS (
      SELECT 1
      FROM pg_catalog.pg_extension
      WHERE extname = 'pg_cron'
    )
    AND COALESCE(
      (
        SELECT setting = pg_catalog.current_database()
        FROM pg_catalog.pg_settings
        WHERE name = 'cron.database_name'
      ),
      NOT pg_catalog.pg_has_role('pg_read_all_settings', 'USAGE')
    )
    AND CASE
      WHEN pg_catalog.to_regnamespace('cron') IS NOT NULL
        THEN pg_catalog.has_schema_privilege('cron', 'USAGE')
      ELSE false
    END
  """

  @pg_cron_jobs_present_sql """
  SELECT EXISTS (
    SELECT 1
    FROM cron.job
    WHERE active AND jobname LIKE 'pgflow:%'
  )
  """

  @cron_schedules_exists_sql """
  SELECT pg_catalog.to_regclass('pgflow.cron_schedules') IS NOT NULL
  """

  @elixir_active_slugs_sql """
  SELECT flow_slug
  FROM pgflow.cron_schedules
  WHERE active
  ORDER BY flow_slug ASC
  """

  @both_backends_active_slugs_sql """
  SELECT DISTINCT sched.flow_slug
  FROM pgflow.cron_schedules AS sched
  INNER JOIN cron.job AS job
    ON job.jobname = 'pgflow:' || sched.flow_slug
  WHERE sched.active
    AND COALESCE(job.active, true)
  ORDER BY sched.flow_slug ASC
  """

  @doc """
  Probes `repo` to determine whether `pg_cron` is usable in the current database.

  Prefers `pgflow.pg_cron_available()` installed by helpers migration V08, and
  falls back to an equivalent inline SQL check when running against a pre-V08
  schema where `pgflow.pg_cron_available()` does not yet exist.

  ## Returns

    * `{:ok, :pg_cron}` - `pg_cron` is installed, bound to this database, and usable
    * `{:ok, :elixir}` - `pg_cron` is unavailable or inaccessible to the current role
    * `{:error, reason}` - database connectivity or unexpected query error
  """
  @spec probe(module()) :: {:ok, :pg_cron | :elixir} | {:error, term()}
  def probe(repo) when is_atom(repo) do
    if in_transaction?(repo) do
      probe_in_transaction(repo)
    else
      probe_helper(repo)
    end
  end

  @doc """
  Resolves the active cron backend for `repo`.

  Explicit `:pg_cron`, `:elixir`, and `:disabled` values are returned directly
  without querying the database. For `:auto`, checks the `:persistent_term`
  cache first and falls back to `probe/1` on a cache miss.

  ## Examples

      iex> PgFlow.Cron.Backend.resolve(MyApp.Repo, :elixir)
      {:ok, :elixir}

      iex> PgFlow.Cron.Backend.resolve(MyApp.Repo, :disabled)
      {:ok, :disabled}
  """
  @spec resolve(module(), configured()) :: {:ok, resolved()} | {:error, term()}
  def resolve(repo, configured \\ :auto)
  def resolve(_repo, :pg_cron), do: {:ok, :pg_cron}
  def resolve(_repo, :elixir), do: {:ok, :elixir}
  def resolve(_repo, :disabled), do: {:ok, :disabled}

  def resolve(repo, :auto) when is_atom(repo) do
    case get_cached(repo) do
      nil -> probe(repo)
      cached -> {:ok, cached}
    end
  end

  @doc """
  Caches the resolved cron backend for `repo` in `:persistent_term`.
  """
  @spec put_cached(module(), resolved()) :: :ok
  def put_cached(repo, backend)
      when is_atom(repo) and backend in [:pg_cron, :elixir, :disabled] do
    :persistent_term.put(cache_key(repo), backend)
  end

  @doc """
  Returns the cached cron backend for `repo`, or `nil` if not cached.
  """
  @spec get_cached(module()) :: resolved() | nil
  def get_cached(repo) when is_atom(repo) do
    :persistent_term.get(cache_key(repo), nil)
  end

  @doc """
  Removes any cached cron backend for `repo` from `:persistent_term`.
  """
  @spec clear_cached(module()) :: :ok
  def clear_cached(repo) when is_atom(repo) do
    :persistent_term.erase(cache_key(repo))
    :ok
  end

  @doc """
  Checks whether `pg_cron` is available and has any active `pgflow:%` jobs.

  Used for split-brain detection when `cron_backend: :elixir` is forced on a
  database that still has active `pg_cron` schedules.
  """
  @spec pg_cron_jobs_present?(module()) :: {:ok, boolean()} | {:error, term()}
  def pg_cron_jobs_present?(repo) when is_atom(repo) do
    case probe(repo) do
      {:ok, :pg_cron} ->
        query_boolean(repo, @pg_cron_jobs_present_sql)

      {:ok, :elixir} ->
        {:ok, false}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Returns the sorted list of `flow_slug` values active in both
  `pgflow.cron_schedules` and `cron.job`.

  Returns `{:ok, []}` when `pg_cron` is unavailable or `pgflow.cron_schedules`
  has not been created yet.
  """
  @spec both_backends_active_slugs(module()) :: {:ok, [String.t()]} | {:error, term()}
  def both_backends_active_slugs(repo) when is_atom(repo) do
    case probe(repo) do
      {:ok, :pg_cron} -> query_schedule_slugs(repo, @both_backends_active_slugs_sql)
      {:ok, :elixir} -> {:ok, []}
      {:error, reason} -> {:error, reason}
    end
  end

  @doc """
  Returns the sorted list of active `flow_slug` values in `pgflow.cron_schedules`.

  These only run on the Elixir scheduler, so they stop when `pg_cron` is selected.
  Returns `{:ok, []}` when the table has not been created yet.
  """
  @spec elixir_active_slugs(module()) :: {:ok, [String.t()]} | {:error, term()}
  def elixir_active_slugs(repo) when is_atom(repo) do
    query_schedule_slugs(repo, @elixir_active_slugs_sql)
  end

  @doc false
  @spec rescue_unavailable((-> result)) :: result | {:error, term()} when result: term()
  def rescue_unavailable(fun) do
    fun.()
  rescue
    error in [DBConnection.ConnectionError, DBConnection.OwnershipError, Postgrex.Error] ->
      {:error, error}

    error in RuntimeError ->
      if String.starts_with?(error.message, "could not lookup Ecto repo"),
        do: {:error, error},
        else: reraise(error, __STACKTRACE__)
  catch
    :exit, {reason, _} when reason in [:noproc, :timeout, :shutdown] -> {:error, reason}
  end

  defp cache_key(repo) do
    # An Ecto repo can point at a different database in the calling process.
    target =
      if function_exported?(repo, :get_dynamic_repo, 0), do: repo.get_dynamic_repo(), else: repo

    {PgFlow, :cron_backend, target}
  end

  defp in_transaction?(repo) do
    Code.ensure_loaded?(repo) and function_exported?(repo, :in_transaction?, 0) and
      repo.in_transaction?()
  end

  defp probe_in_transaction(repo) do
    case query_boolean(repo, @pg_cron_available_exists_sql) do
      {:ok, true} -> probe_helper(repo)
      {:ok, false} -> probe_fallback(repo)
      {:error, reason} -> {:error, reason}
    end
  end

  defp probe_helper(repo) do
    case repo.query(@pg_cron_available_sql, []) do
      {:ok, %{rows: [[available?]]}} when is_boolean(available?) ->
        {:ok, bool_to_backend(available?)}

      {:error, %Postgrex.Error{postgres: %{code: :undefined_function}}} ->
        probe_fallback(repo)

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp probe_fallback(repo) do
    case repo.query(@pg_cron_available_fallback_sql, []) do
      {:ok, %{rows: [[available?]]}} when is_boolean(available?) ->
        {:ok, bool_to_backend(available?)}

      {:error, %Postgrex.Error{postgres: %{code: :insufficient_privilege}}} ->
        {:ok, :elixir}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp query_schedule_slugs(repo, sql) do
    case query_boolean(repo, @cron_schedules_exists_sql) do
      {:ok, true} -> fetch_slugs(repo, sql)
      {:ok, false} -> {:ok, []}
      {:error, reason} -> {:error, reason}
    end
  end

  defp fetch_slugs(repo, sql) do
    case repo.query(sql, []) do
      {:ok, %{rows: rows}} -> {:ok, Enum.map(rows, fn [slug] -> slug end)}
      {:error, reason} -> {:error, reason}
    end
  end

  defp query_boolean(repo, sql) do
    case repo.query(sql, []) do
      {:ok, %{rows: [[value]]}} when is_boolean(value) -> {:ok, value}
      {:error, reason} -> {:error, reason}
    end
  end

  defp bool_to_backend(true), do: :pg_cron
  defp bool_to_backend(false), do: :elixir
end
