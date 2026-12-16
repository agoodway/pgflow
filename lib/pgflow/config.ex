defmodule PgFlow.Config do
  @moduledoc """
  Configuration validation and management for PgFlow.

  Uses NimbleOptions to validate configuration options passed to PgFlow.start_link/1.

  ## Options

    * `:repo` (required) - The Ecto repository module to use for database operations.
    * `:flows` (optional) - List of flow modules to automatically register on startup. Default: `[]`.
    * `:jobs` (optional) - List of job modules to automatically register on startup. Default: `[]`.
    * `:worker_name` (optional) - Human-readable name for workers in logs. Default: auto-generated from flow slug.
    * `:max_concurrency` (optional) - Maximum number of parallel tasks per worker. Default: `10`.
    * `:batch_size` (optional) - Number of messages to fetch per poll cycle. Default: `10`.
    * `:signal_strategy` (optional) - Signal detection strategy. `:polling` (adaptive backoff) or `:notify` (LISTEN/NOTIFY). Default: `:polling`.
    * `:heartbeat_interval` (optional) - Milliseconds between worker heartbeats. Default: `10000`. Max: `20_000`.
    * `:min_poll_interval` (optional) - Minimum milliseconds between polls (fastest rate). Default: `1000`. Max: `300_000` (5 minutes).
    * `:max_poll_interval` (optional) - Maximum milliseconds between polls (slowest rate during backoff). Default: `5000`. Max: `300_000` (5 minutes).
    * `:notify_fallback_interval` (optional) - Milliseconds between fallback polls when using `:notify` strategy. Default: `30000`. Max: `600_000` (10 minutes).
    * `:notify_throttle_ms` (optional) - Throttle interval for pgmq LISTEN/NOTIFY trigger. Default: `250`.
    * `:notify_trigger` (optional) - `:deferred` recreates pgmq's notify trigger `DEFERRABLE INITIALLY DEFERRED` when workers boot with `signal_strategy: :notify`; `:pgmq_default` keeps the immediate trigger pgmq creates. Default: `:deferred`.
    * `:notify_lock_timeout_ms` (optional) - Milliseconds the `:deferred` trigger install waits for the queue table lock before failing and retrying with backoff. Default: `2000`.
    * `:notify_url` (optional) - Direct (unpooled) PostgreSQL URL for `PgFlow.Signal.Notify` (`LISTEN`) when `:repo` connects through a transaction-mode pooler (such as PgBouncer or Neon's `-pooler` endpoint). Must reach the same database as `:repo`. Use `?ssl=true` to enable TLS; `sslmode` is not supported. Default: `nil` (uses `:repo` config).
    * `:recovery_interval` (optional) - Milliseconds between stalled task recovery sweeps. Default: `15_000`.
    * `:stale_threshold` (optional) - Buffer in seconds added beyond a task's effective (step or flow) `opt_timeout` before it is considered stalled. Default: `60`.
    * `:attach_default_logger` (optional) - Whether to attach the default telemetry logger. Default: `false`.
    * `:pubsub` (optional) - Phoenix.PubSub module for broadcasting telemetry events to LiveViews. Default: `nil` (disabled).
    * `:worker_options` (optional) - Map of flow or job module to per-worker option keywords (`:max_concurrency`, `:batch_size`). Keys must be listed in `:flows` or `:jobs`; an entry applies whether `PgFlow.FlowStarter` or `PgFlow.start_worker/2` starts that module's worker, and `start_worker/2` options override it. Default: `%{}`.
    * `:cron_backend` (optional) - Cron scheduler backend. `:auto` (use `pg_cron` when available, otherwise fall back to the Elixir OTP scheduler), `:pg_cron`, `:elixir`, or `:disabled`. Default: `:auto`.
    * `:cron_poll_interval` (optional) - Maximum milliseconds between Elixir cron scheduler sweeps. Default: `15_000`. Max: `300_000` (5 minutes).
    * `:cron_timezone` (optional) - Default IANA time zone name for `PgFlow.Definitions.schedule/4` on the Elixir backend (must be a non-empty string). Generated migrations use `--cron-timezone` instead. Default: `"Etc/UTC"`.

  ## Interval Constraints

    * `min_poll_interval` must be <= `max_poll_interval`
    * `heartbeat_interval` must not exceed 20 seconds (20,000 ms)
    * `max_poll_interval` must not exceed 5 minutes (300,000 ms)
    * `notify_fallback_interval` must not exceed 10 minutes (600,000 ms)
    * `cron_poll_interval` must not exceed 5 minutes (300,000 ms)

  ## Examples

      config = PgFlow.Config.validate!(
        repo: MyApp.Repo,
        flows: [MyApp.Flows.ProcessOrder],
        max_concurrency: 20,
        signal_strategy: :notify
      )

  """

  alias PgFlow.Config.RepoValidator
  alias PgFlow.Queries.Pgmq
  alias PgFlow.WorkerOptions

  # Maximum allowed values for interval configurations
  @max_poll_interval_limit 300_000
  @max_fallback_interval_limit 600_000
  @max_heartbeat_interval_limit 20_000
  @max_cron_poll_interval_limit 300_000

  @schema [
    repo: [
      type: :atom,
      required: true,
      doc: "The Ecto repository module to use for database operations"
    ],
    flows: [
      type: {:list, :atom},
      default: [],
      doc: "List of flow modules to automatically register on startup"
    ],
    jobs: [
      type: {:list, :atom},
      default: [],
      doc: "List of job modules to automatically register on startup"
    ],
    worker_name: [
      type: {:or, [:string, nil]},
      default: nil,
      doc: "Human-readable name prefix for workers in logs (default: pgflow-{flow_slug})"
    ],
    max_concurrency: [
      type: :pos_integer,
      default: 10,
      doc: "Maximum number of parallel tasks per worker"
    ],
    batch_size: [
      type: :pos_integer,
      default: 10,
      doc: "Number of messages to fetch per poll cycle"
    ],
    signal_strategy: [
      type: {:in, [:polling, :notify]},
      default: :polling,
      doc: "Signal detection strategy: :polling (adaptive backoff) or :notify (LISTEN/NOTIFY)"
    ],
    heartbeat_interval: [
      type: :pos_integer,
      default: 10_000,
      doc: "Milliseconds between worker heartbeats (maximum: 20000)"
    ],
    min_poll_interval: [
      type: :pos_integer,
      default: 1_000,
      doc: "Minimum milliseconds between polls (fastest rate when queue is active)"
    ],
    max_poll_interval: [
      type: :pos_integer,
      default: 5_000,
      doc: "Maximum milliseconds between polls (slowest rate during backoff when queue is idle)"
    ],
    notify_fallback_interval: [
      type: :pos_integer,
      default: 30_000,
      doc: "Milliseconds between fallback polls when using :notify strategy (safety net)"
    ],
    notify_throttle_ms: [
      type: :non_neg_integer,
      default: Pgmq.default_throttle_ms(),
      doc: "Throttle interval in ms for pgmq LISTEN/NOTIFY trigger (0 = every insert notifies)"
    ],
    notify_trigger: [
      type: {:in, [:deferred, :pgmq_default]},
      default: Pgmq.default_trigger(),
      doc:
        "Notify trigger installed in :notify mode: :deferred (DEFERRABLE INITIALLY DEFERRED, runs at commit) or :pgmq_default (pgmq's immediate trigger)"
    ],
    notify_lock_timeout_ms: [
      type: :pos_integer,
      default: Pgmq.default_lock_timeout_ms(),
      doc:
        "Milliseconds the :deferred notify trigger install waits for the queue table lock before failing; FlowStarter retries with backoff"
    ],
    notify_url: [
      type: {:or, [:string, nil]},
      default: nil,
      doc:
        "Direct (unpooled) PostgreSQL URL for PgFlow.Signal.Notify when :repo uses a transaction-mode pooler (e.g. PgBouncer or Neon's -pooler endpoint)"
    ],
    recovery_interval: [
      type: :pos_integer,
      default: 15_000,
      doc: "Milliseconds between stalled task recovery sweeps"
    ],
    stale_threshold: [
      type: :pos_integer,
      default: 60,
      doc:
        "Buffer in seconds beyond a task's effective (step or flow) opt_timeout before it is considered stalled"
    ],
    attach_default_logger: [
      type: :boolean,
      default: false,
      doc:
        "Whether to attach the default telemetry logger (disabled by default since PgFlow.Logger handles structured logging)"
    ],
    pubsub: [
      type: {:or, [:atom, nil]},
      default: nil,
      doc:
        "Phoenix.PubSub module for broadcasting telemetry events. When set, attaches the telemetry-to-PubSub bridge."
    ],
    worker_options: [
      type: {:map, :atom, :keyword_list},
      default: %{},
      doc:
        "Map of flow or job module to per-worker option keywords (:max_concurrency, :batch_size)"
    ],
    cron_backend: [
      type: {:in, [:auto, :pg_cron, :elixir, :disabled]},
      default: :auto,
      doc: "Cron scheduler backend: :auto, :pg_cron, :elixir, or :disabled"
    ],
    cron_poll_interval: [
      type: :pos_integer,
      default: 15_000,
      doc: "Maximum milliseconds between Elixir cron scheduler sweeps (maximum: 300000)"
    ],
    cron_timezone: [
      type: :string,
      default: "Etc/UTC",
      doc: "Default IANA time zone name for cron schedules"
    ]
  ]

  @doc """
  Validates the given configuration options.

  Raises `ArgumentError` if the configuration is invalid.

  ## Examples

      iex> PgFlow.Config.validate!(repo: MyApp.Repo)
      [repo: MyApp.Repo, flows: [], max_concurrency: 10, ...]

      iex> PgFlow.Config.validate!(flows: [MyFlow])
      ** (ArgumentError) required :repo option not found

  """
  @spec validate!(keyword()) :: keyword()
  def validate!(opts) when is_list(opts) do
    case NimbleOptions.validate(opts, @schema) do
      {:ok, config} ->
        RepoValidator.validate_repo!(config[:repo])
        validate_intervals!(config)
        validate_cron_timezone!(config)
        validate_queue_identity!(config)
        validate_worker_options!(config)
        config

      {:error, error} ->
        raise ArgumentError, "invalid PgFlow configuration: #{Exception.message(error)}"
    end
  end

  @doc """
  Returns the NimbleOptions schema for PgFlow configuration.
  """
  @spec schema() :: keyword()
  def schema, do: @schema

  # Validates interval configuration constraints
  defp validate_intervals!(config) do
    min_poll = config[:min_poll_interval]
    max_poll = config[:max_poll_interval]
    fallback = config[:notify_fallback_interval]
    heartbeat = config[:heartbeat_interval]
    cron_poll = config[:cron_poll_interval]

    if heartbeat > @max_heartbeat_interval_limit do
      raise ArgumentError,
            "heartbeat_interval (#{heartbeat}ms) exceeds maximum allowed " <>
              "(#{@max_heartbeat_interval_limit}ms = 20 seconds); PgFlow considers workers healthy for 30 seconds"
    end

    if min_poll > max_poll do
      raise ArgumentError,
            "min_poll_interval (#{min_poll}ms) must be <= max_poll_interval (#{max_poll}ms)"
    end

    if max_poll > @max_poll_interval_limit do
      raise ArgumentError,
            "max_poll_interval (#{max_poll}ms) exceeds maximum allowed (#{@max_poll_interval_limit}ms = 5 minutes)"
    end

    if fallback > @max_fallback_interval_limit do
      raise ArgumentError,
            "notify_fallback_interval (#{fallback}ms) exceeds maximum allowed (#{@max_fallback_interval_limit}ms = 10 minutes)"
    end

    if cron_poll > @max_cron_poll_interval_limit do
      raise ArgumentError,
            "cron_poll_interval (#{cron_poll}ms) exceeds maximum allowed " <>
              "(#{@max_cron_poll_interval_limit}ms = 5 minutes)"
    end

    :ok
  end

  defp validate_cron_timezone!(config) do
    if String.trim(config[:cron_timezone]) == "" do
      raise ArgumentError, "cron_timezone must be a non-empty string"
    end

    :ok
  end

  defp validate_worker_options!(config) do
    allowed = config[:flows] ++ config[:jobs]

    Enum.each(config[:worker_options], fn {module, opts} ->
      if module not in allowed do
        raise ArgumentError,
              "worker_options key #{inspect(module)} is not listed in :flows or :jobs"
      end

      WorkerOptions.validate!(opts)
    end)
  end

  defp validate_queue_identity!(config) do
    collision =
      (List.wrap(config[:flows]) ++ List.wrap(config[:jobs]))
      |> Enum.uniq()
      |> Enum.map(&flow_slug!/1)
      |> PgFlow.Slug.find_case_collision()

    case collision do
      nil ->
        :ok

      {queue, [first, second | _]} ->
        raise ArgumentError,
              "flows #{inspect(first)} and #{inspect(second)} share PGMQ queue #{inspect(queue)}; " <>
                "pgflow 0.17.2 rejects case-insensitive flow slug collisions"
    end
  end

  defp flow_slug!(module) when is_atom(module) do
    if Code.ensure_loaded?(module) and function_exported?(module, :__pgflow_slug__, 0) do
      module.__pgflow_slug__()
    else
      raise ArgumentError,
            "#{inspect(module)} is not a PgFlow flow or job module (missing __pgflow_slug__/0)"
    end
  end
end
