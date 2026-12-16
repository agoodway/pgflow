defmodule PgFlow.Signal.Notify do
  @moduledoc """
  Manages PostgreSQL LISTEN/NOTIFY for pgmq queue notifications.

  Uses pgmq's built-in `enable_notify_insert` (pgmq 1.8.0+) to receive instant
  wake-up signals when messages are inserted into queue tables. Dispatches
  `:poll_now` messages to registered worker processes.

  Built on `Postgrex.Notifications` which is the purpose-built solution for
  PostgreSQL LISTEN/NOTIFY. Notifications are delivered asynchronously via
  messages to the process that called `listen/2`.

  pgmq keeps `pgmq.notify_insert_throttle` UNLOGGED, so crash recovery
  empties it, and so does Neon whenever a compute restarts. A queue whose
  throttle row is missing sends no NOTIFY, and its workers fall back to their
  slow poll. Every `:throttle_reconcile_interval_ms` this process runs
  `PgFlow.Queries.Pgmq.restore_notify_throttle_rows/3` for the queues its
  workers listen on: one statement that restores missing rows, writes nothing
  when every row is present, and never changes a trigger or locks a queue
  table.
  """

  use GenServer

  require Logger

  alias PgFlow.Queries.Pgmq
  alias PgFlow.Slug

  @min_pgmq_version "1.8.0"
  @registration_retry_base_ms 1_000
  @registration_retry_max_ms 30_000
  @default_throttle_reconcile_interval_ms 30_000
  # Postgrex prefers :socket and :socket_dir over :hostname, so they are part of
  # the target that :notify_url replaces.
  @target_keys [:hostname, :port, :database, :username, :password, :socket_dir, :socket]
  @transport_keys [:ssl, :ssl_opts, :socket_options, :parameters]
  # Postgrex rejects or misreads many other URL query parameters as strings.
  @url_keys [:ssl | @target_keys]

  @type worker_entry :: %{
          worker_pid: pid(),
          monitor_ref: reference(),
          listen_ref: reference() | nil
        }

  @type state :: %{
          repo: module(),
          notify_throttle_ms: non_neg_integer(),
          throttle_reconcile_interval_ms: pos_integer(),
          conn: pid() | nil,
          workers: %{String.t() => worker_entry()},
          channels: %{String.t() => String.t()}
        }

  # Client API

  @doc """
  Starts the Signal.Notify process.

  ## Options

    * `:repo` - (required) The Ecto repository module
    * `:notify_url` - (optional) Direct (unpooled) PostgreSQL URL for the
      `Postgrex.Notifications` (`LISTEN`) connection when `:repo` connects
      through a transaction-mode pooler (such as PgBouncer or Neon's `-pooler`
      endpoint). Must reach the same database as `:repo`. When `nil` or `""`,
      connects using `:repo`'s configuration.
    * `:notify_throttle_ms` - (optional) Throttle interval for pgmq notifications (default: 250)
    * `:throttle_reconcile_interval_ms` - (optional) Milliseconds between
      checks that restore missing `pgmq.notify_insert_throttle` rows
      (default: #{@default_throttle_reconcile_interval_ms})
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc false
  @spec connection_opts(module(), String.t() | nil) :: keyword()
  def connection_opts(repo, notify_url \\ nil) do
    repo
    |> repo_to_connection_opts(notify_url)
    |> Keyword.put(:auto_reconnect, true)
  end

  @doc """
  Registers a worker for notifications on a queue.

  Starts listening on the queue's channel. Note that `pgmq.enable_notify_insert`
  must be called separately (done by PgFlow.Supervisor) before registration.
  """
  @spec register_worker(GenServer.server(), String.t(), pid()) :: :ok | {:error, term()}
  def register_worker(server \\ __MODULE__, flow_slug, worker_pid) do
    GenServer.call(server, {:register_worker, flow_slug, worker_pid})
  end

  @doc """
  Registers a replacement worker without blocking its supervisor restart.

  Transient LISTEN failures retry with capped exponential backoff while the
  replacement remains alive. Initial registration remains synchronous through
  `register_worker/3` so `PgFlow.FlowStarter` can report startup failures.
  """
  @spec register_worker_async(GenServer.server(), String.t(), pid()) :: :ok
  def register_worker_async(server \\ __MODULE__, flow_slug, worker_pid) do
    GenServer.cast(server, {:register_worker_async, flow_slug, worker_pid})
  end

  @doc """
  Unregisters a worker from notifications.
  """
  @spec unregister_worker(GenServer.server(), String.t()) :: :ok
  def unregister_worker(server \\ __MODULE__, flow_slug) do
    GenServer.call(server, {:unregister_worker, flow_slug})
  end

  # GenServer Callbacks

  @impl GenServer
  def init(opts) do
    repo = Keyword.fetch!(opts, :repo)
    notify_url = Keyword.get(opts, :notify_url)
    throttle_ms = Keyword.get(opts, :notify_throttle_ms, Pgmq.default_throttle_ms())

    reconcile_ms =
      Keyword.get(opts, :throttle_reconcile_interval_ms, @default_throttle_reconcile_interval_ms)

    verify_pgmq_version!(repo)

    # Start the Postgrex.Notifications connection
    conn_opts = connection_opts(repo, notify_url)

    case Postgrex.Notifications.start_link(conn_opts) do
      {:ok, conn} ->
        state = %{
          repo: repo,
          notify_throttle_ms: throttle_ms,
          throttle_reconcile_interval_ms: reconcile_ms,
          conn: conn,
          workers: %{},
          channels: %{}
        }

        schedule_throttle_reconcile(reconcile_ms)
        {:ok, state}

      {:error, reason} ->
        {:stop, reason}
    end
  end

  @impl GenServer
  def handle_call({:register_worker, flow_slug, worker_pid}, _from, state) do
    case register_worker_binding(state, flow_slug, worker_pid) do
      {:ok, state} ->
        {:reply, :ok, state}

      {:error, reason, state} ->
        Logger.error("Signal.Notify: failed to listen for #{flow_slug}: #{inspect(reason)}")
        {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:unregister_worker, flow_slug}, _from, state) do
    case Map.pop(state.workers, flow_slug) do
      {%{monitor_ref: monitor_ref, listen_ref: listen_ref}, workers} ->
        Process.demonitor(monitor_ref, [:flush])
        maybe_unlisten(state.conn, listen_ref)
        disable_notify(state.repo, flow_slug)

        channel = pgmq_channel(Slug.queue_name(flow_slug))
        state = %{state | workers: workers, channels: Map.delete(state.channels, channel)}
        {:reply, :ok, state}

      {nil, _workers} ->
        {:reply, :ok, state}
    end
  end

  @impl GenServer
  def handle_cast({:register_worker_async, flow_slug, worker_pid}, state) do
    {:noreply, register_worker_binding_with_retry(state, flow_slug, worker_pid, 1)}
  end

  @impl GenServer
  def handle_info({:notification, _conn_pid, _listen_ref, channel, _payload}, state) do
    with flow_slug when not is_nil(flow_slug) <- Map.get(state.channels, channel),
         %{worker_pid: pid} <- Map.get(state.workers, flow_slug) do
      send(pid, :poll_now)
    end

    {:noreply, state}
  end

  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    case find_worker_by_pid(state.workers, pid) do
      {flow_slug, entry} ->
        maybe_unlisten(state.conn, entry.listen_ref)

        channel = pgmq_channel(Slug.queue_name(flow_slug))

        {:noreply,
         %{
           state
           | workers: Map.delete(state.workers, flow_slug),
             channels: Map.delete(state.channels, channel)
         }}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info({:retry_register_worker, flow_slug, worker_pid, attempt}, state) do
    cond do
      not Process.alive?(worker_pid) ->
        {:noreply, state}

      registered_worker?(state, flow_slug, worker_pid) ->
        {:noreply, state}

      newer_worker_registered?(state, flow_slug, worker_pid) ->
        {:noreply, state}

      true ->
        {:noreply, register_worker_binding_with_retry(state, flow_slug, worker_pid, attempt)}
    end
  end

  def handle_info(:reconcile_throttle, state) do
    reconcile_throttle_rows(state)
    schedule_throttle_reconcile(state.throttle_reconcile_interval_ms)
    {:noreply, state}
  end

  def handle_info(_message, state) do
    {:noreply, state}
  end

  # Private helpers

  defp schedule_throttle_reconcile(interval_ms),
    do: Process.send_after(self(), :reconcile_throttle, interval_ms)

  # Restores missing throttle rows for the queues of registered workers and
  # logs each queue whose notifications were silent. Failures are logged and
  # retried on the next tick.
  defp reconcile_throttle_rows(state) do
    queue_names = state.workers |> Map.keys() |> Enum.map(&Slug.queue_name/1)

    case Pgmq.restore_notify_throttle_rows(state.repo, queue_names, state.notify_throttle_ms) do
      {:ok, []} ->
        :ok

      {:ok, restored} ->
        Logger.warning(
          "Signal.Notify: restored missing pgmq.notify_insert_throttle rows for " <>
            "#{Enum.join(restored, ", ")}; these queues sent no NOTIFY until now"
        )

      {:error, reason} ->
        Logger.warning(
          "Signal.Notify: failed to check pgmq.notify_insert_throttle rows: #{inspect(reason)}"
        )
    end
  end

  defp register_worker_binding(state, flow_slug, worker_pid) do
    if Process.alive?(worker_pid) do
      do_register_worker_binding(state, flow_slug, worker_pid)
    else
      {:error, :worker_not_alive, state}
    end
  end

  defp do_register_worker_binding(state, flow_slug, worker_pid) do
    queue_name = Slug.queue_name(flow_slug)
    channel = pgmq_channel(queue_name)
    monitor_ref = Process.monitor(worker_pid)
    notifications_module = Map.get(state, :notifications_module, Postgrex.Notifications)

    listen_result =
      try do
        notifications_module.listen(state.conn, channel)
      catch
        :exit, reason -> {:listen_exit, reason}
      end

    # Issue the new LISTEN first, then tear down the prior binding on success.
    # If listen/2 fails, the old binding remains intact.
    case listen_result do
      {status, listen_ref} when status in [:ok, :eventually] ->
        state = cleanup_existing_worker(state, flow_slug)

        state = %{
          state
          | workers:
              Map.put(state.workers, flow_slug, %{
                worker_pid: worker_pid,
                monitor_ref: monitor_ref,
                listen_ref: listen_ref
              }),
            channels: Map.put(state.channels, channel, flow_slug)
        }

        {:ok, state}

      {:error, reason} ->
        Process.demonitor(monitor_ref, [:flush])
        {:error, reason, state}

      {:listen_exit, reason} ->
        Process.demonitor(monitor_ref, [:flush])
        {:error, {:listen_exit, reason}, state}
    end
  end

  defp register_worker_binding_with_retry(state, flow_slug, worker_pid, attempt) do
    if Process.alive?(worker_pid) do
      case register_worker_binding(state, flow_slug, worker_pid) do
        {:ok, state} ->
          state

        {:error, reason, state} ->
          delay = registration_retry_delay(attempt)

          Logger.warning(
            "Signal.Notify: failed to bind replacement for #{flow_slug}, retrying in #{delay}ms: #{inspect(reason)}"
          )

          Process.send_after(
            self(),
            {:retry_register_worker, flow_slug, worker_pid, attempt + 1},
            delay
          )

          state
      end
    else
      state
    end
  end

  defp registered_worker?(state, flow_slug, worker_pid) do
    match?(%{worker_pid: ^worker_pid}, Map.get(state.workers, flow_slug))
  end

  defp newer_worker_registered?(state, flow_slug, worker_pid) do
    case Map.get(state.workers, flow_slug) do
      %{worker_pid: registered_pid} when registered_pid != worker_pid ->
        Process.alive?(registered_pid)

      _ ->
        false
    end
  end

  defp registration_retry_delay(attempt) do
    exponent = min(attempt - 1, 5)
    min(@registration_retry_base_ms * Integer.pow(2, exponent), @registration_retry_max_ms)
  end

  defp find_worker_by_pid(workers, pid) do
    Enum.find(workers, fn {_slug, entry} -> entry.worker_pid == pid end)
  end

  # Clear any prior monitor + LISTEN for this flow_slug before re-registering.
  # Repeated registration (worker restart, FlowStarter retry) must not leak
  # monitor refs or LISTEN bindings on the Postgrex.Notifications connection.
  # pgmq notify remains enabled — this is a worker re-bind, not a full teardown.
  defp cleanup_existing_worker(state, flow_slug) do
    case Map.get(state.workers, flow_slug) do
      nil ->
        state

      %{monitor_ref: monitor_ref, listen_ref: listen_ref} ->
        Process.demonitor(monitor_ref, [:flush])
        maybe_unlisten(state.conn, listen_ref)
        channel = pgmq_channel(Slug.queue_name(flow_slug))

        %{
          state
          | workers: Map.delete(state.workers, flow_slug),
            channels: Map.delete(state.channels, channel)
        }
    end
  end

  defp pgmq_channel(queue_name), do: "pgmq.q_#{queue_name}.INSERT"

  defp maybe_unlisten(_conn, nil), do: :ok
  defp maybe_unlisten(conn, listen_ref), do: Postgrex.Notifications.unlisten(conn, listen_ref)

  defp disable_notify(repo, flow_slug) do
    case Pgmq.disable_notify_insert(repo, Slug.queue_name(flow_slug)) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning("Failed to disable notify for #{flow_slug}: #{inspect(reason)}")
    end
  end

  defp repo_to_connection_opts(repo, notify_url)
       when is_binary(notify_url) and notify_url != "" do
    url_opts = parse_notify_url!(notify_url)

    repo.config()
    |> Keyword.take(@transport_keys)
    |> drop_server_name()
    |> merge_notify_url_opts(Keyword.take(url_opts, @url_keys))
    |> ensure_sslmode_honored!(url_opts[:sslmode])
  end

  # `repo.config/0` already has the repo's `:url` parsed and merged in.
  defp repo_to_connection_opts(repo, _notify_url),
    do: Keyword.take(repo.config(), @target_keys ++ @transport_keys)

  # Ecto's parser errors quote the whole URL, so replace them to keep the
  # password out of boot failures and logs.
  defp parse_notify_url!(url) do
    case parse_url(url) do
      {:ok, opts} ->
        opts

      :error ->
        raise ArgumentError,
              "invalid :notify_url, expected postgres://user:password@host:port/database " <>
                "with special characters in the user and password percent-encoded"
    end
  end

  defp parse_url(url) do
    {:ok, Ecto.Repo.Supervisor.parse_url(url)}
  rescue
    _error in Ecto.InvalidURLError -> :error
  end

  # An explicit server name in the repo config names the pooler. Postgrex keeps
  # an existing value, so drop it and let Postgrex use the :notify_url host.
  # `:disable` is not a host name and stays.
  defp drop_server_name(transport_opts) do
    Enum.map(transport_opts, fn
      {key, tls_opts} when key in [:ssl, :ssl_opts] and is_list(tls_opts) ->
        {key, Enum.reject(tls_opts, &pinned_server_name?/1)}

      opt ->
        opt
    end)
  end

  defp pinned_server_name?({:server_name_indication, name}), do: name != :disable
  defp pinned_server_name?(_opt), do: false

  # Mirror Ecto.Repo.Supervisor: keep keyword-list :ssl options from repo config
  # when the URL only specifies ssl=true, while still allowing ssl=false to
  # override.
  defp merge_notify_url_opts(transport_opts, notify_opts) do
    notify_opts =
      if is_list(transport_opts[:ssl]) and notify_opts[:ssl] == true do
        Keyword.delete(notify_opts, :ssl)
      else
        notify_opts
      end

    Keyword.merge(transport_opts, notify_opts)
  end

  # Neither Ecto nor Postgrex reads `sslmode`, so without :ssl the connection
  # would be unencrypted despite the URL asking for TLS.
  defp ensure_sslmode_honored!(opts, sslmode) do
    if sslmode in ["require", "verify-ca", "verify-full"] and opts[:ssl] in [nil, false] do
      raise ArgumentError,
            ":notify_url sets sslmode=#{sslmode}, which Postgrex ignores, and TLS is not " <>
              "enabled. Add ssl=true to the URL or set :ssl in the repo config"
    end

    opts
  end

  defp verify_pgmq_version!(repo) do
    case check_pgmq_version(repo) do
      {:ok, _version} ->
        :ok

      {:error, :version_too_low, version} ->
        raise """
        PgFlow signal_strategy: :notify requires pgmq >= #{@min_pgmq_version}.
        Found: #{version}

        Either:
        1. Upgrade pgmq in your database to #{@min_pgmq_version} or later
        2. Use signal_strategy: :polling instead (no pgmq version requirement)

        To upgrade pgmq, run in psql:
          ALTER EXTENSION pgmq UPDATE TO '#{@min_pgmq_version}';

        Or update your docker-compose/database setup to use a newer pgmq version.
        """

      {:error, :not_installed} ->
        raise """
        PgFlow signal_strategy: :notify requires pgmq extension.
        The pgmq extension is not installed in the database.

        Install pgmq >= #{@min_pgmq_version} or use signal_strategy: :polling instead.
        """
    end
  end

  defp check_pgmq_version(repo) do
    case Pgmq.get_pgmq_version(repo) do
      {:ok, version} ->
        if version_gte?(version, @min_pgmq_version),
          do: {:ok, version},
          else: {:error, :version_too_low, version}

      {:error, :not_installed} ->
        {:error, :not_installed}

      {:error, reason} ->
        Logger.error("Failed to check pgmq version: #{inspect(reason)}")
        {:error, :not_installed}
    end
  end

  defp version_gte?(current, minimum) do
    with {:ok, current_ver} <- current |> normalize_version() |> Version.parse(),
         {:ok, min_ver} <- minimum |> normalize_version() |> Version.parse() do
      Version.compare(current_ver, min_ver) in [:gt, :eq]
    else
      _ -> current >= minimum
    end
  end

  defp normalize_version(version) do
    version
    |> String.trim()
    |> String.split(".")
    |> Enum.take(3)
    |> Enum.join(".")
  end
end
