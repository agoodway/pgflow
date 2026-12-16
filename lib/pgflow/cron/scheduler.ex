defmodule PgFlow.Cron.Scheduler do
  @moduledoc """
  Supervised scheduler for explicitly registered Elixir cron schedules.

  Automatic mode probes the database at startup and stays idle when pg_cron
  is available. Active schedulers use PostgreSQL row locks and the database
  clock to coordinate across nodes without requiring Erlang distribution.
  """

  use GenServer
  require Logger

  alias PgFlow.Cron.{Backend, Sweep}

  @locked_row_delay 1_000

  @type status :: %{
          configured_backend: Backend.configured(),
          resolved_backend: Backend.resolved() | nil,
          state: :resolving | :active | :idle
        }

  @type result :: %{
          initialized: non_neg_integer(),
          triggered: non_neg_integer(),
          skipped: non_neg_integer(),
          next_due_at: DateTime.t() | nil
        }

  @doc """
  Starts a scheduler for the supplied repository.

  ## Options

    * `:repo` - Ecto repository (required).
    * `:name` - Registration name, defaults to this module. Use nil for an unnamed process.
    * `:cron_backend` - Defaults to `:auto`.
    * `:cron_poll_interval` - Maximum poll interval in milliseconds, defaults to 15,000.

  ## Examples

      {:ok, pid} = PgFlow.Cron.Scheduler.start_link(repo: MyApp.Repo, cron_backend: :elixir)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))
  end

  @doc "Returns the configured and resolved backends and current state, e.g. `status(pid)`."
  @spec status(GenServer.server()) :: status()
  def status(server \\ __MODULE__), do: GenServer.call(server, :status)

  @doc "Runs one sweep on an active scheduler, e.g. `tick(pid)`, returning the number of starts."
  @spec tick(GenServer.server()) :: {:ok, non_neg_integer()} | {:error, term()}
  def tick(server \\ __MODULE__), do: GenServer.call(server, :tick, :infinity)

  @doc """
  Initializes and triggers a bounded batch of Elixir schedules in independent transactions.

  A missed schedule starts once and advances past the current time. A failed
  transaction leaves its occurrence due and other schedules can still run.

  ## Options

    * `:now` - UTC DateTime for deterministic sweeps. Defaults to the PostgreSQL clock.
    * `:batch_limit` - Maximum rows each for initialization and triggering, default 50.
    * `:skip_unschedulable` - Map of slugs to unchanged, invalid schedule update timestamps.

  ## Examples

      {:ok, summary} = PgFlow.Cron.Scheduler.run_due(MyApp.Repo, batch_limit: 10)
  """
  @spec run_due(module(), keyword()) :: {:ok, result()} | {:error, term()}
  def run_due(repo, opts \\ []) do
    case Sweep.run(repo, opts) do
      {:ok, %{error: nil} = result} ->
        {:ok, Map.take(result, [:initialized, :triggered, :skipped, :next_due_at])}

      {:ok, %{error: reason}} ->
        {:error, reason}

      {:error, _} = error ->
        error
    end
  end

  @impl true
  def init(opts) do
    state = %{
      repo: Keyword.fetch!(opts, :repo),
      configured_backend: Keyword.get(opts, :cron_backend, :auto),
      resolved_backend: nil,
      state: :resolving,
      interval: Keyword.get(opts, :cron_poll_interval, 15_000),
      backoff: 1_000,
      timer: nil,
      ignored: %{},
      failed: []
    }

    {:ok, state, {:continue, :resolve_backend}}
  end

  @impl true
  def handle_continue(:resolve_backend, state) do
    case resolve(state.repo, state.configured_backend) do
      {:ok, backend} ->
        Backend.put_cached(state.repo, backend)
        {:noreply, activate(%{state | resolved_backend: backend})}

      {:error, reason} ->
        Logger.warning("Cron backend resolution failed, retrying: #{inspect(reason)}")
        retry = %{state | backoff: min(30_000, state.backoff * 2)}
        {:noreply, schedule(retry, :resolve_backend, state.backoff + jitter())}
    end
  end

  @impl true
  def handle_call(:status, _, state) do
    {:reply, Map.take(state, [:configured_backend, :resolved_backend, :state]), state}
  end

  def handle_call(:tick, _, %{state: :active} = state) do
    Process.cancel_timer(state.timer)
    {result, state} = sweep(state)
    {:reply, result, state}
  end

  def handle_call(:tick, _, state), do: {:reply, {:ok, 0}, state}

  @impl true
  def handle_info({:timeout, ref, :resolve_backend}, %{timer: ref} = state) do
    {:noreply, %{state | timer: nil}, {:continue, :resolve_backend}}
  end

  def handle_info({:timeout, ref, :tick}, %{timer: ref} = state) do
    {_result, state} = sweep(state)
    {:noreply, state}
  end

  def handle_info(msg, state) do
    Logger.debug("Cron scheduler ignored unexpected message: #{inspect(msg)}")
    {:noreply, state}
  end

  defp resolve(repo, configured) do
    Backend.rescue_unavailable(fn ->
      case configured do
        :auto -> probe(repo)
        :elixir -> check_existing_jobs(repo)
        other -> Backend.resolve(repo, other)
      end
    end)
  end

  defp probe(repo) do
    with {:ok, :pg_cron} <- Backend.probe(repo),
         {:ok, stopped} <- Backend.elixir_active_slugs(repo) do
      if stopped != [] do
        Logger.warning(
          "pg_cron is now available, so these Elixir schedules no longer run: " <>
            "#{Enum.join(stopped, ", ")}. Schedule them again on pg_cron, or set cron_backend: :elixir"
        )
      end

      {:ok, :pg_cron}
    end
  end

  defp check_existing_jobs(repo) do
    case Backend.pg_cron_jobs_present?(repo) do
      {:ok, true} ->
        Logger.warning(
          "Active pgflow:* jobs in cron.job alongside the Elixir scheduler may cause duplicate starts"
        )

      {:ok, false} ->
        :ok

      {:error, reason} ->
        Logger.warning("Unable to check for existing pg_cron jobs: #{inspect(reason)}")
    end

    {:ok, :elixir}
  end

  defp activate(%{resolved_backend: :elixir} = state) do
    {_result, state} = sweep(%{state | state: :active})
    state
  end

  defp activate(state) do
    Logger.info(
      "PgFlow.Cron.Scheduler resolved backend #{inspect(state.resolved_backend)}; OTP scheduler idle"
    )

    %{state | state: :idle}
  end

  defp sweep(state) do
    case Sweep.run(state.repo, skip_unschedulable: state.ignored, failed: state.failed) do
      {:ok, result} ->
        reply = if result.error, do: {:error, result.error}, else: {:ok, result.triggered}
        state = %{state | ignored: result.ignored, failed: result.failed}
        {reply, schedule(state, :tick, delay(result, state.interval))}

      {:error, reason} ->
        Logger.warning("Cron sweep failed: #{inspect(reason)}")
        {{:error, reason}, schedule(state, :tick, state.interval)}
    end
  end

  defp delay(%{next_due_at: nil}, interval), do: interval

  defp delay(%{next_due_at: next, db_now: now} = result, interval) do
    idle? = result.triggered + result.initialized + result.skipped == 0

    wait =
      case max(0, DateTime.diff(next, now, :millisecond)) do
        # Another session holds the due row, so give it time to finish.
        0 when idle? -> @locked_row_delay
        remaining -> remaining
      end

    min(interval, wait + jitter())
  end

  defp jitter, do: :rand.uniform(501) - 1

  defp schedule(state, event, delay) do
    %{state | timer: :erlang.start_timer(delay, self(), event)}
  end
end
