defmodule PgFlow.FlowCompiler do
  @moduledoc """
  Compiles flow definitions into SQL statements.

  This module transforms `PgFlow.Flow.Definition` structs into executable SQL
  that registers flows and steps in the pgflow database schema. The generated
  SQL is intended to be run inside Ecto migrations.

  **Note:** Normal worker startup verifies definitions through
  `PgFlow.Worker.Bootstrap.prepare/2` and upstream `ensure_flow_compiled/4`.
  Generated migrations remain an explicit Elixir compatibility extension; they
  do not replace startup verification.

  ## Generated SQL

  For each flow, the compiler generates:
  1. A `SELECT pgflow.create_flow(...)` call to create the flow record and PGMQ queue
  2. A `SELECT pgflow.add_step(...)` call for each step in the flow
  3. For scheduled flows, a `SELECT pgflow.schedule_cron(...)` call by default
     (or `SELECT cron.schedule(...)` when `cron_backend: :pg_cron` is specified)

  ## Example

      definition = MyApp.Flows.ArticleFlow.__pgflow_definition__()
      sql_statements = PgFlow.FlowCompiler.compile(definition)

      # Returns:
      # [
      #   "SELECT pgflow.create_flow('article_flow', 3, 5, 120)",
      #   "SELECT pgflow.add_step('article_flow', 'fetch_article', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')",
      #   ...
      # ]

  """

  alias PgFlow.Flow.{Definition, Step}

  @cron_backends [:auto, :pg_cron, :elixir]

  @type cron_backend :: :auto | :pg_cron | :elixir

  @doc """
  Compiles a flow definition into a list of SQL statements.

  Returns a list of SQL strings that, when executed in order, will register
  the flow and all its steps in the database.

  ## Parameters

    * `definition` - A `PgFlow.Flow.Definition` struct

  ## Options

    * `:include_cron?` - Include compiler-generated cron scheduling SQL.
      Defaults to `true`.
    * `:cron_backend` - Cron backend target (`:auto`, `:pg_cron`, or `:elixir`).
      Defaults to `:auto`, which emits portable `SELECT pgflow.schedule_cron(...)` SQL.
    * `:cron_timezone` - Non-empty IANA timezone name passed to `pgflow.schedule_cron/5`
      when `:cron_backend` is `:auto` or `:elixir`. Defaults to `"Etc/UTC"`.

  ## Returns

    * A list of SQL statement strings

  ## Example

      iex> definition = %PgFlow.Flow.Definition{
      ...>   slug: :test_flow,
      ...>   module: TestFlow,
      ...>   opts: [max_attempts: 3, base_delay: 5, timeout: 60],
      ...>   steps: [
      ...>     %PgFlow.Flow.Step{slug: :step_a},
      ...>     %PgFlow.Flow.Step{slug: :step_b, depends_on: [:step_a]}
      ...>   ]
      ...> }
      iex> PgFlow.FlowCompiler.compile(definition)
      [
        "SELECT pgflow.create_flow('test_flow', 3, 5, 60)",
        "SELECT pgflow.add_step('test_flow', 'step_a', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')",
        "SELECT pgflow.add_step('test_flow', 'step_b', ARRAY['step_a']::text[], NULL, NULL, NULL, NULL, 'single')"
      ]

  """
  @spec compile(Definition.t(), keyword()) :: [String.t()]
  def compile(%Definition{} = definition, opts \\ []) do
    flow_sql = create_flow_sql(definition)
    step_sqls = Enum.map(definition.steps, &add_step_sql(definition.slug, &1))
    base_sql = [flow_sql | step_sqls]

    opts =
      Keyword.validate!(opts,
        include_cron?: true,
        cron_backend: :auto,
        cron_timezone: "Etc/UTC"
      )

    include_cron? = opts |> Keyword.fetch!(:include_cron?) |> validate_include_cron!()
    cron_backend = opts |> Keyword.fetch!(:cron_backend) |> validate_cron_backend!()
    cron_timezone = opts |> Keyword.fetch!(:cron_timezone) |> validate_cron_timezone!()

    case {include_cron?, get_cron_expression(definition.module)} do
      {false, _cron_expression} ->
        base_sql

      {true, nil} ->
        base_sql

      {true, cron_expression} ->
        cron_input = get_cron_input(definition.module)

        cron_sql =
          cron_schedule_sql(
            definition.slug,
            cron_expression,
            cron_input,
            cron_backend: cron_backend,
            cron_timezone: cron_timezone
          )

        base_sql ++ [cron_sql]
    end
  end

  defp validate_include_cron!(include_cron?) when is_boolean(include_cron?), do: include_cron?

  defp validate_include_cron!(include_cron?) do
    raise ArgumentError,
          "include_cron? must be a boolean, got: #{inspect(include_cron?)}"
  end

  defp validate_cron_backend!(backend) when backend in @cron_backends, do: backend

  defp validate_cron_backend!(backend) do
    raise ArgumentError,
          "cron_backend must be one of #{inspect(@cron_backends)}, got: #{inspect(backend)}"
  end

  defp validate_cron_timezone!(timezone) do
    if valid_cron_timezone?(timezone) do
      timezone
    else
      raise ArgumentError,
            "cron_timezone must be a non-empty string, got: #{inspect(timezone)}"
    end
  end

  defp valid_cron_timezone?(timezone), do: is_binary(timezone) and String.trim(timezone) != ""

  @doc """
  Generates the SQL to create a flow.

  ## Parameters

    * `definition` - A `PgFlow.Flow.Definition` struct

  ## Returns

    * A SQL string for creating the flow

  """
  @spec create_flow_sql(Definition.t()) :: String.t()
  def create_flow_sql(%Definition{slug: slug, opts: opts}) do
    flow_slug = Atom.to_string(slug)
    max_attempts = Keyword.get(opts, :max_attempts, 3)
    base_delay = Keyword.get(opts, :base_delay, 1)
    timeout = Keyword.get(opts, :timeout, 60)

    "SELECT pgflow.create_flow(#{sql_value(flow_slug)}, #{sql_value(max_attempts)}, #{sql_value(base_delay)}, #{sql_value(timeout)})"
  end

  @doc """
  Generates the SQL to add a step to a flow.

  ## Parameters

    * `flow_slug` - The flow slug atom
    * `step` - A `PgFlow.Flow.Step` struct

  ## Returns

    * A SQL string for adding the step

  """
  @spec add_step_sql(atom(), Step.t()) :: String.t()
  def add_step_sql(flow_slug, %Step{} = step) do
    # pgflow.add_step(flow_slug, step_slug, deps_slugs[], max_attempts, base_delay, timeout, start_delay, step_type
    #   [, required_input_pattern, forbidden_input_pattern, when_unmet, when_exhausted])
    #
    # The condition args are optional columns with SQL-side DEFAULTs (when_unmet
    # defaults to 'skip', when_exhausted to 'fail'). Postgres only allows mixed
    # positional/named calls with positional args first, so the 8 required
    # params stay positional and any condition opts the step actually set are
    # appended as named args - letting SQL own the defaults instead of us
    # duplicating them here.
    positional_args = [
      sql_value(Atom.to_string(flow_slug)),
      sql_value(Atom.to_string(step.slug)),
      sql_array(step.depends_on),
      sql_value(step.max_attempts),
      sql_value(step.base_delay),
      sql_value(step.timeout),
      sql_value(step.start_delay),
      sql_value(Atom.to_string(step.step_type))
    ]

    named_args =
      [
        pattern_arg("required_input_pattern", step.if, step.if_defined?),
        pattern_arg("forbidden_input_pattern", step.if_not, step.if_not_defined?),
        named_arg("when_unmet", step.when_unmet, &sql_mode/1),
        named_arg("when_exhausted", step.when_exhausted, &sql_mode/1)
      ]
      |> Enum.reject(&is_nil/1)

    "SELECT pgflow.add_step(#{Enum.join(positional_args ++ named_args, ", ")})"
  end

  # SQL value encoding helpers

  @spec sql_value(nil | String.t() | integer() | atom()) :: String.t()
  defp sql_value(nil), do: "NULL"
  defp sql_value(0), do: "NULL"
  defp sql_value(value) when is_binary(value), do: "'#{escape(value)}'"
  defp sql_value(value) when is_integer(value), do: Integer.to_string(value)
  defp sql_value(value) when is_atom(value), do: sql_value(Atom.to_string(value))

  @spec sql_array([atom()]) :: String.t()
  defp sql_array([]), do: "ARRAY[]::text[]"

  defp sql_array(items) when is_list(items) do
    values = Enum.map_join(items, ", ", &"'#{Atom.to_string(&1)}'")
    "ARRAY[#{values}]::text[]"
  end

  # Builds a `name => encoded_value` named-arg fragment, or nil when the step
  # didn't set the value (so it's omitted and the SQL DEFAULT applies).
  @spec named_arg(String.t(), term(), (term() -> String.t())) :: String.t() | nil
  defp named_arg(_name, nil, _encode), do: nil
  defp named_arg(name, value, encode), do: "#{name} => #{encode.(value)}"

  defp pattern_arg(name, value, defined?) do
    if defined? or not is_nil(value), do: "#{name} => #{sql_json(value)}"
  end

  defp sql_json(value), do: "'#{escape(Jason.encode!(value))}'::jsonb"

  # when_unmet / when_exhausted are NOT NULL; never emit SQL NULL for modes.
  defp sql_mode(:skip_cascade), do: "'skip-cascade'"
  defp sql_mode(mode) when mode in [:fail, :skip], do: "'#{mode}'"

  @spec escape(String.t()) :: String.t()
  defp escape(str) when is_binary(str) do
    String.replace(str, "'", "''")
  end

  # Cron scheduling helpers

  @doc """
  Generates the SQL to schedule a flow/job cron entry.

  By default (`cron_backend: :auto`) and for `cron_backend: :elixir`, this emits
  a portable `SELECT pgflow.schedule_cron(...)` call installed by Helpers V08.
  When `cron_backend: :pg_cron` is explicitly selected, it emits the legacy
  `SELECT cron.schedule(...)` statement directly.

  ## Parameters

    * `slug` - The flow/job slug atom
    * `expression` - The cron expression string (e.g., `"0 * * * *"`)
    * `input` - The input map to pass to the flow/job
    * `opts` - Keyword list of options

  ## Options

    * `:cron_backend` - Cron backend target (`:auto`, `:pg_cron`, or `:elixir`).
      Defaults to `:auto`.
    * `:cron_timezone` - Non-empty IANA timezone name used for `:auto` and `:elixir`.
      Defaults to `"Etc/UTC"`.

  ## Returns

    * A SQL string for scheduling the cron job

  """
  @spec cron_schedule_sql(atom(), String.t(), map(), keyword()) :: String.t()
  def cron_schedule_sql(slug, expression, input, opts \\ []) do
    opts = Keyword.validate!(opts, cron_backend: :auto, cron_timezone: "Etc/UTC")
    cron_backend = opts |> Keyword.fetch!(:cron_backend) |> validate_cron_backend!()
    cron_timezone = opts |> Keyword.fetch!(:cron_timezone) |> validate_cron_timezone!()

    flow_slug = Atom.to_string(slug)
    json_input = Jason.encode!(input)

    case cron_backend do
      :pg_cron ->
        job_name = "pgflow:#{flow_slug}"

        command =
          "SELECT pgflow.start_flow('#{escape(flow_slug)}', '#{escape(json_input)}'::jsonb)"

        quoted_command =
          if String.contains?(command, "$$"), do: "'#{escape(command)}'", else: "$$#{command}$$"

        "SELECT cron.schedule('#{escape(job_name)}', '#{escape(expression)}', #{quoted_command})"

      backend when backend in [:auto, :elixir] ->
        "SELECT pgflow.schedule_cron('#{escape(flow_slug)}', '#{escape(expression)}', '#{escape(json_input)}'::jsonb, '#{escape(cron_timezone)}', '#{backend}')"
    end
  end

  @doc """
  Generates idempotent SQL to unschedule a flow/job cron entry.

  By default (`cron_backend: :auto`) and for `cron_backend: :elixir`, this emits
  `SELECT pgflow.unschedule_cron(...)`. When `cron_backend: :pg_cron` is explicitly
  selected, it emits an owner-scoped `SELECT cron.unschedule(jobid) FROM cron.job ...`
  statement that only targets a matching schedule owned by the current PostgreSQL user.

  ## Parameters

    * `slug` - The flow/job slug atom
    * `opts` - Keyword list of options

  ## Options

    * `:cron_backend` - Cron backend target (`:auto`, `:pg_cron`, or `:elixir`).
      Defaults to `:auto`.

  ## Returns

    * A SQL string for unscheduling the cron job

  """
  @spec cron_unschedule_sql(atom(), keyword()) :: String.t()
  def cron_unschedule_sql(slug, opts \\ []) do
    opts = Keyword.validate!(opts, cron_backend: :auto)
    cron_backend = opts |> Keyword.fetch!(:cron_backend) |> validate_cron_backend!()
    flow_slug = Atom.to_string(slug)

    case cron_backend do
      :pg_cron ->
        job_name = "pgflow:#{flow_slug}"

        "SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname = '#{escape(job_name)}' AND username = CURRENT_USER"

      backend when backend in [:auto, :elixir] ->
        "SELECT pgflow.unschedule_cron('#{escape(flow_slug)}', '#{backend}')"
    end
  end

  @doc """
  Checks if the flow module has a cron expression configured.

  ## Parameters

    * `module` - The flow module

  ## Returns

    * `true` if the module has a cron expression, `false` otherwise

  """
  @spec has_cron?(module()) :: boolean()
  def has_cron?(module) do
    get_cron_expression(module) != nil
  end

  @doc false
  @spec parse_cron_opts(keyword()) ::
          {:ok, [cron_backend: cron_backend(), cron_timezone: String.t()]} | {:error, String.t()}
  def parse_cron_opts(opts) when is_list(opts) do
    with {:ok, cron_backend} <- parse_cron_backend(Keyword.get(opts, :cron_backend, "auto")),
         {:ok, cron_timezone} <- parse_cron_timezone(Keyword.get(opts, :cron_timezone, "Etc/UTC")) do
      {:ok, [cron_backend: cron_backend, cron_timezone: cron_timezone]}
    end
  end

  # Private helpers for getting cron config from module and CLI options

  defp parse_cron_backend("auto"), do: {:ok, :auto}
  defp parse_cron_backend("pg_cron"), do: {:ok, :pg_cron}
  defp parse_cron_backend("elixir"), do: {:ok, :elixir}

  defp parse_cron_backend(other) do
    {:error,
     "Invalid --cron-backend value: #{inspect(other)}. Expected one of: auto, pg_cron, elixir."}
  end

  defp parse_cron_timezone(timezone) do
    if valid_cron_timezone?(timezone) do
      {:ok, timezone}
    else
      {:error,
       "Invalid --cron-timezone value: #{inspect(timezone)}. Expected a non-empty string."}
    end
  end

  defp get_cron_expression(module) do
    if function_exported?(module, :__pgflow_cron_expression__, 0) do
      module.__pgflow_cron_expression__()
    else
      nil
    end
  end

  defp get_cron_input(module) do
    if function_exported?(module, :__pgflow_cron_input__, 0) do
      module.__pgflow_cron_input__()
    else
      %{}
    end
  end
end
