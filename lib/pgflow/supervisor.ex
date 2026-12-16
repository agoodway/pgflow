defmodule PgFlow.Supervisor do
  @moduledoc """
  Main supervisor for PgFlow components.

  This supervisor is started by `PgFlow.start_link/1` and manages the core
  PgFlow processes including:

  - TaskSupervisor - Supervises async task execution
  - WorkerSupervisor - Supervises flow workers
  - StalledTaskRecovery - Recovers orphaned tasks

  ## Supervision Tree

      PgFlow.Supervisor
      ├── Task.Supervisor (PgFlow.TaskSupervisor)
      ├── PgFlow.WorkerSupervisor
      ├── PgFlow.Worker.StalledTaskRecovery
      ├── PgFlow.FlowStarter
      └── PgFlow.Cron.Scheduler (automatic or Elixir backend)

  """

  use Supervisor
  require Logger

  alias PgFlow.{Config, FlowStarter, Telemetry, WorkerSupervisor}
  alias PgFlow.Cron.{Backend, Scheduler}
  alias PgFlow.Queries.Pgmq
  alias PgFlow.Signal
  alias PgFlow.Worker.StalledTaskRecovery

  @task_supervisor PgFlow.TaskSupervisor

  @doc """
  Starts the PgFlow supervisor with the given configuration.

  The configuration should be validated using `PgFlow.Config.validate!/1`.

  ## Examples

      config = PgFlow.Config.validate!(repo: MyApp.Repo, flows: [MyFlow])
      {:ok, pid} = PgFlow.Supervisor.start_link(config)

  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(config) when is_list(config) do
    Supervisor.start_link(__MODULE__, config, name: __MODULE__)
  end

  @impl true
  def init(config) do
    # Ensure config has all defaults applied, even if started directly
    # (e.g. {PgFlow.Supervisor, repo: MyRepo} without going through PgFlow.start_link)
    # Only Signal.Notify needs :notify_url; keep its credentials out of the
    # config every other child receives.
    {notify_url, config} = config |> Config.validate!() |> Keyword.pop(:notify_url)

    repo = Keyword.fetch!(config, :repo)
    flows = Keyword.get(config, :flows, [])
    jobs = Keyword.get(config, :jobs, [])
    attach_logger = Keyword.get(config, :attach_default_logger, false)

    pubsub = Keyword.get(config, :pubsub)

    if attach_logger, do: Telemetry.attach_default_logger()
    if pubsub, do: Telemetry.PubSub.attach(pubsub: pubsub)

    signal_strategy = Keyword.get(config, :signal_strategy, :polling)
    notify_throttle_ms = Keyword.get(config, :notify_throttle_ms, Pgmq.default_throttle_ms())

    children =
      List.flatten([
        {Task.Supervisor, name: @task_supervisor},
        notify_child(signal_strategy, repo, notify_throttle_ms, notify_url),
        {WorkerSupervisor, config},
        {StalledTaskRecovery, config},
        {FlowStarter,
         repo: repo,
         flows: flows,
         jobs: jobs,
         signal_strategy: signal_strategy,
         notify_throttle_ms: notify_throttle_ms,
         notify_trigger: Keyword.fetch!(config, :notify_trigger),
         notify_lock_timeout_ms: Keyword.fetch!(config, :notify_lock_timeout_ms)},
        cron_child(repo, config[:cron_backend], config)
      ])

    # Use :rest_for_one so if TaskSupervisor crashes, WorkerSupervisor
    # and StalledTaskRecovery (which depend on it) also restart
    result = Supervisor.init(children, strategy: :rest_for_one)

    Logger.info("PgFlow.Supervisor started with repo: #{inspect(repo)}")

    result
  end

  # Private Functions

  defp cron_child(repo, backend, _config) when backend in [:pg_cron, :disabled] do
    Backend.put_cached(repo, backend)
    []
  end

  defp cron_child(repo, backend, config) do
    if backend == :auto, do: Backend.clear_cached(repo), else: Backend.put_cached(repo, backend)
    [{Scheduler, config}]
  end

  defp notify_child(:notify, repo, throttle_ms, notify_url),
    do: [{Signal.Notify, [repo: repo, notify_throttle_ms: throttle_ms, notify_url: notify_url]}]

  defp notify_child(_strategy, _repo, _throttle_ms, _notify_url), do: []
end
