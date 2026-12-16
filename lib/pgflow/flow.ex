defmodule PgFlow.Flow do
  @moduledoc """
  A macro-based DSL for defining pgflow workflows.

  This module provides a declarative way to define workflow steps with dependencies,
  retries, timeouts, and array processing capabilities. Use it by calling `use PgFlow.Flow`
  in your flow module.

  ## Example

      defmodule MyApp.Flows.Example do
        use PgFlow.Flow

        @flow queue: :example, max_attempts: 3, base_delay: 5, timeout: 60

        step :first do
          fn input, ctx ->
            %{result: input["value"] * 2}
          end
        end

        step :second, depends_on: [:first] do
          fn deps, ctx ->
            %{doubled: deps.first["result"]}
          end
        end

        map :process_items, array: :second do
          fn item, ctx ->
            %{processed: item}
          end
        end
      end

  ## Flow Options

  The `@flow` module attribute accepts the following options:

    * `:queue` - (required) atom identifier for the flow queue (also accepts `:slug` as alias)
    * `:max_attempts` - maximum retry attempts for failed steps (default: 1)
    * `:base_delay` - base delay in seconds for exponential backoff (default: 1)
    * `:timeout` - step execution timeout in seconds (default: 30)
    * `:cron` - (optional) declare a recurring schedule for this flow with sub-options:
      * `:schedule` - (required) cron schedule string (e.g., "@hourly", "0 9 * * *")
      * `:input` - (optional) static input map passed to each scheduled run

  ## Step Options

  Steps defined with `step/2` or `step/3` accept these options:

    * `:depends_on` - list of step atoms this step depends on
    * `:handler` - module implementing PgFlow.StepHandler (alternative to block)
    * `:max_attempts` - override flow-level max_attempts
    * `:base_delay` - override flow-level base_delay
    * `:timeout` - override flow-level timeout
    * `:start_delay` - seconds to delay before starting this step
    * `:if` - map pattern that must match for the step to run (optional)
    * `:if_not` - map pattern that must not match for the step to run (optional)
    * `:when_unmet` - what happens when `:if` or `:if_not` is not satisfied:
      `:fail`, `:skip`, or `:skip_cascade` (default `:skip` when a condition is set)
    * `:when_exhausted` - what happens when retries are exhausted: `:fail`, `:skip`, or `:skip_cascade`
      (default `:fail`)

  ### Conditional Step Execution

  Steps can be made conditional using `:if` or `:if_not` options with PostgreSQL `@>` (contains)
  pattern matching on JSON objects:

  #### Root Steps

  For root steps (those with no dependencies), the pattern is matched against the flow's
  input map:

      step :process, if: %{"mode" => "active"} do
        fn input, _ctx ->
          # Only runs if input contains {"mode" => "active"}
          %{processed: true}
        end
      end

  #### Dependent Steps

  For steps with dependencies, the pattern is matched against a map built from the
  dependencies' outputs: `%{dep_slug => output}`:

      step :charge, depends_on: [:validate] do
        fn deps, _ctx ->
          %{charged: true}
        end
      end

      step :send_receipt, depends_on: [:charge], if: %{"charge" => %{"success" => true}} do
        fn deps, _ctx ->
          # Only runs if deps.charge contains {"success" => true}
          %{sent: true}
        end
      end

  #### Condition Behavior

  - **`:when_unmet`** - Action when condition is not satisfied (requires `:if` or `:if_not`; default `:skip`):
    - `:skip` - Skip this step; its key is omitted from dependent step inputs
    - `:skip_cascade` - Skip this step and all steps downstream of it (transitively)
    - `:fail` - Fail this step (bypassing handler execution)

  - **`:when_exhausted`** - Action when retries exhaust (default `:fail`):
    - `:skip` - Skip after max retries
    - `:skip_cascade` - Skip after max retries and cascade to dependents
    - `:fail` - Fail after max retries

  #### Omitted-Key Contract

  When a non-cascade-skipped dependency is skipped, its key is **omitted** from the
  dependent handler's input map. This allows handlers to distinguish "dependency not run"
  from "dependency ran but returned nil":

      # If :validate is skipped (non-cascade), deps will be %{}
      # If :validate ran and returned %{"valid" => false}, deps will be %{"validate" => %{"valid" => false}}
      step :charge, depends_on: [:validate] do
        fn deps, _ctx ->
          if Map.has_key?(deps, "validate") do
            # validate ran
            %{charged: true}
          else
            # validate was skipped — this step executes but should handle the missing dep
            %{charged: false, reason: :dependency_skipped}
          end
        end
      end

  #### Type Violation Exception

  Retry exhaustion (`:when_exhausted`) does not apply to TYPE_VIOLATION errors;
  such errors fail immediately regardless of retry settings.

  ## Map Options

  Map steps defined with `map/2` or `map/3` accept step options plus:

    * `:array` - step slug whose output array to process (for dependent maps)

  ## Generated Functions

  Using this module generates the following callback functions:

    * `__pgflow_definition__/0` - returns a `PgFlow.Flow.Definition` struct
    * `__pgflow_slug__/0` - returns the flow slug atom
    * `__pgflow_steps__/0` - returns the raw step definitions
    * `__pgflow_handler__/1` - pattern-matched functions for each step

  ## Runtime Flow Definition

  For dynamic (runtime-defined) flows, see `PgFlow.Client.upsert_flow/2`, which accepts
  the same conditional options as the DSL.

  """

  @doc """
  Defines a single execution step in the workflow.

  ## Options

  See the moduledoc "Step Options" section for the complete list. Notably:

    * `:if` - Map the input/deps must match (JSON `@>` containment)
    * `:if_not` - Map the input/deps must not match
    * `:when_unmet` - Action when condition fails (`:fail | :skip | :skip_cascade`, default `:skip`)
    * `:when_exhausted` - Action when retries exhaust (`:fail | :skip | :skip_cascade`, default `:fail`)

  ## Examples

      # Basic step with inline handler
      step :fetch_data do
        fn input, ctx ->
          %{data: fetch_from_api(input["url"])}
        end
      end

      # Step with dependencies
      step :transform, depends_on: [:fetch_data] do
        fn deps, ctx ->
          %{transformed: transform(deps.fetch_data["data"])}
        end
      end

      # Step with conditional execution (matches against input)
      step :premium_step, if: %{"plan" => "premium"} do
        fn input, ctx ->
          %{premium_feature: true}
        end
      end

      # Step with conditional execution (matches against dependencies)
      step :charge, depends_on: [:validate], if: %{"validate" => %{"valid" => true}} do
        fn deps, ctx ->
          %{charged: true}
        end
      end

      # Step with module handler
      step :validate, handler: MyApp.ValidateHandler

      # Step with custom retry settings
      step :flaky_operation, max_attempts: 5, base_delay: 10 do
        fn input, ctx ->
          perform_operation()
        end
      end

  For more on conditional execution, see the "Conditional Step Execution" section in the moduledoc.

  """
  defmacro step(slug, opts \\ [], do: block) do
    quote do
      @pgflow_steps {unquote(slug), :step, unquote(opts), unquote(Macro.escape(block))}
    end
  end

  @doc """
  Defines an array processing step that executes a handler for each item.

  ## Options

  Map steps accept all step options (see `step/3`), plus:

    * `:array` - (optional) step slug whose output array to process. If omitted,
      the map is a root map processing the flow's input array.

  Conditional options (`:if`, `:if_not`, `:when_unmet`, `:when_exhausted`) apply
  to the map step itself, not to individual items.

  ## Examples

      # Root map over the flow's input array
      map :process_users do
        fn user, ctx ->
          %{processed: process_user(user)}
        end
      end

      # Map over output from another step
      map :enrich_items, array: :fetch_items do
        fn item, ctx ->
          %{enriched: enrich(item)}
        end
      end

      # Map with conditional execution (skipped if condition unmet)
      map :premium_enrichment, array: :items, if: %{"plan" => "premium"} do
        fn item, ctx ->
          %{enriched: enrich_premium(item)}
        end
      end

      # Map with module handler
      map :validate_each, array: :items, handler: MyApp.ValidateItemHandler

      # Map with custom settings
      map :slow_processing, array: :items, timeout: 120 do
        fn item, ctx ->
          %{result: slow_process(item)}
        end
      end

  For more on conditional execution, see the "Conditional Step Execution" section in the moduledoc.

  """
  defmacro map(slug, opts \\ [], do: block) do
    quote do
      @pgflow_steps {unquote(slug), :map, unquote(opts), unquote(Macro.escape(block))}
    end
  end

  @doc false
  defmacro __using__(_opts) do
    quote do
      import PgFlow.Flow, only: [step: 2, step: 3, map: 2, map: 3]

      Module.register_attribute(__MODULE__, :flow, persist: false)
      Module.register_attribute(__MODULE__, :pgflow_steps, accumulate: true, persist: false)

      @before_compile PgFlow.Flow
    end
  end

  alias PgFlow.DSL.Validation
  alias PgFlow.Flow.{Definition, Step}

  @doc false
  defmacro __before_compile__(env) do
    flow_attrs = Module.get_attribute(env.module, :flow)
    steps = Module.get_attribute(env.module, :pgflow_steps) |> Enum.reverse()

    validate_flow_attrs!(flow_attrs, env)

    Enum.each(steps, fn {_slug, _type, opts, _block} ->
      Validation.validate_step_opts!(opts, env)
    end)

    {slug, flow_opts, cron_expression, cron_input} = extract_flow_config(flow_attrs, env)
    Validation.validate_slug!(slug, :flow, env)
    Validation.validate_step_slugs!(Enum.map(steps, &elem(&1, 0)), slug, env)

    # Generate handler functions for each step
    handler_clauses = generate_handler_clauses(steps)

    # Generate step definitions
    step_defs =
      generate_step_definitions(
        steps,
        flow_opts[:max_attempts],
        flow_opts[:base_delay],
        flow_opts[:timeout]
      )

    quote do
      @doc """
      Returns the flow slug.
      """
      def __pgflow_slug__, do: unquote(slug)

      @doc """
      Returns the raw step definitions.
      """
      def __pgflow_steps__, do: unquote(Macro.escape(steps))

      @doc """
      Returns the flow definition struct.
      """
      def __pgflow_definition__ do
        %unquote(Definition){
          slug: unquote(slug),
          module: __MODULE__,
          steps: unquote(Macro.escape(step_defs)),
          opts: unquote(Macro.escape(flow_opts))
        }
      end

      @doc """
      Returns the cron expression, or nil if not scheduled.
      """
      def __pgflow_cron_expression__, do: unquote(cron_expression)

      @doc """
      Returns the static cron input map.
      """
      def __pgflow_cron_input__, do: unquote(Macro.escape(cron_input))

      @doc """
      Pattern-matched handler function for each step.
      """
      unquote_splicing(handler_clauses)

      # Catch-all clause for undefined steps
      def __pgflow_handler__(slug) do
        raise "No handler defined for step: #{inspect(slug)}"
      end
    end
  end

  # Generate handler function clauses for each step
  defp generate_handler_clauses(steps) do
    Enum.map(steps, fn {slug, _type, opts, block} ->
      generate_handler_clause(slug, opts, block)
    end)
  end

  defp generate_handler_clause(slug, opts, block) do
    if Keyword.has_key?(opts, :handler) do
      generate_module_handler(slug, Keyword.fetch!(opts, :handler))
    else
      generate_inline_handler(slug, block)
    end
  end

  defp generate_module_handler(slug, handler_module) do
    quote do
      def __pgflow_handler__(unquote(slug)) do
        fn input, context ->
          unquote(handler_module).handle(input, context)
        end
      end
    end
  end

  defp generate_inline_handler(slug, block) do
    quote do
      def __pgflow_handler__(unquote(slug)) do
        unquote(block)
      end
    end
  end

  # Generate step definition structs
  defp generate_step_definitions(steps, default_max_attempts, default_base_delay, default_timeout) do
    Enum.map(steps, fn {slug, type, opts, _block} ->
      max_attempts = Keyword.get(opts, :max_attempts, default_max_attempts)
      base_delay = Keyword.get(opts, :base_delay, default_base_delay)
      timeout = Keyword.get(opts, :timeout, default_timeout)
      start_delay = Keyword.get(opts, :start_delay, 0)
      array = Keyword.get(opts, :array)

      # For map steps with :array option, convert to depends_on
      depends_on =
        case {type, array} do
          {:map, source} when is_atom(source) and not is_nil(source) -> [source]
          _ -> Keyword.get(opts, :depends_on, [])
        end

      step_type =
        case type do
          :step -> :single
          :map -> :map
        end

      %Step{
        slug: slug,
        step_type: step_type,
        depends_on: depends_on,
        max_attempts: max_attempts,
        base_delay: base_delay,
        timeout: timeout,
        start_delay: start_delay,
        if: Keyword.get(opts, :if),
        if_not: Keyword.get(opts, :if_not),
        if_defined?: Keyword.has_key?(opts, :if),
        if_not_defined?: Keyword.has_key?(opts, :if_not),
        when_unmet: Keyword.get(opts, :when_unmet),
        when_exhausted: Keyword.get(opts, :when_exhausted)
      }
    end)
  end

  # Validation and config extraction helpers to reduce __before_compile__ complexity

  defp validate_flow_attrs!(nil, env) do
    raise CompileError,
      file: env.file,
      line: env.line,
      description: "Missing @flow attribute. You must define @flow with at least a :queue option."
  end

  defp validate_flow_attrs!(flow_attrs, env) do
    unless Keyword.has_key?(flow_attrs, :queue) or Keyword.has_key?(flow_attrs, :slug) do
      raise CompileError,
        file: env.file,
        line: env.line,
        description:
          "Missing :queue in @flow attribute. You must define @flow with a :queue option."
    end
  end

  defp extract_flow_config(flow_attrs, env) do
    slug = Keyword.get(flow_attrs, :queue) || Keyword.fetch!(flow_attrs, :slug)
    max_attempts = Keyword.get(flow_attrs, :max_attempts, 1)
    base_delay = Keyword.get(flow_attrs, :base_delay, 1)
    timeout = Keyword.get(flow_attrs, :timeout, 30)

    {cron_expression, cron_input} = extract_cron_config(flow_attrs, env)

    flow_opts = [
      max_attempts: max_attempts,
      base_delay: base_delay,
      timeout: timeout
    ]

    {slug, flow_opts, cron_expression, cron_input}
  end

  defp extract_cron_config(flow_attrs, env) do
    case Keyword.get(flow_attrs, :cron) do
      nil -> {nil, %{}}
      cron_opts -> Validation.validate_cron_option!(cron_opts, env)
    end
  end
end
