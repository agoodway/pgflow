if Code.ensure_loaded?(Phoenix.LiveView) and Code.ensure_loaded?(LiveFilter) do
  defmodule PgFlowDashboard.Live.RunsLive.Index do
    @moduledoc """
    Runs list page with LiveFilter-based filtering.

    Uses URL-driven filters for shareable links and Ecto queries via QueryBuilder.
    """

    use Phoenix.LiveView

    alias LiveFilter.{Filter, Pagination, Params.Serializer}
    alias PgFlow.{Definitions, Runs}
    alias PgFlowDashboard.Components.{Layouts, ProgressBar, StatusBadge, TypeBadge}
    alias PgFlowDashboard.Live.LiveHelpers

    # Years outside this range can overflow a PostgreSQL timestamp.
    @years 0..9999

    defp filter_config(socket) do
      [
        LiveFilter.select(:flow_type,
          label: "Type",
          options: [
            {"Flow", "flow"},
            {"Job", "job"}
          ],
          icon: "hero-squares-2x2",
          default_visible: true
        ),
        LiveFilter.select(:flow_slug,
          label: "Queue",
          options: queue_options(socket.assigns),
          icon: "hero-queue-list",
          default_visible: true
        ),
        LiveFilter.select(:status,
          label: "Status",
          options: [
            {"Running", "started"},
            {"Completed", "completed"},
            {"Failed", "failed"}
          ],
          icon: "hero-signal",
          default_visible: true
        ),
        LiveFilter.datetime_range(:started_at,
          label: "Started",
          icon: "hero-calendar-days",
          default_visible: true
        )
      ]
    end

    defp queue_options(assigns) do
      flows = Map.get(assigns, :flows, [])
      jobs = Map.get(assigns, :jobs, [])
      crons = Map.get(assigns, :crons, [])

      flow_opts = Enum.map(flows, fn f -> {f.flow_slug, f.flow_slug} end)
      job_opts = Enum.map(jobs, fn j -> {j.flow_slug, j.flow_slug} end)
      cron_opts = Enum.map(crons, fn c -> {c.flow_slug, c.flow_slug} end)

      (flow_opts ++ job_opts ++ cron_opts)
      |> Enum.uniq_by(fn {_, slug} -> slug end)
      |> Enum.sort_by(fn {label, _} -> label end)
    end

    @impl true
    def mount(_params, session, socket) do
      {:cont, socket} = LiveHelpers.on_mount(session, socket)

      socket =
        socket
        |> assign(:page_title, "Runs")
        |> assign(:base_path, session["base_path"] || "/pgflow")
        |> assign(runs: [], load_error: nil, searching: false)
        |> load_flows_and_jobs()
        |> LiveHelpers.subscribe_to_updates()
        |> LiveHelpers.schedule_refresh()

      {:ok, socket}
    end

    @impl true
    def handle_params(params, _uri, socket) do
      config = filter_config(socket)
      params = clean_params(params)
      {filters, remaining} = LiveFilter.from_params(params, config)
      opts = operational_filters(filters)

      if opts[:started_after] || opts[:started_before] do
        {pagination, remaining} = LiveFilter.pagination_from_params(remaining, default_limit: 50)

        socket =
          socket
          |> LiveFilter.init(config, filters)
          |> assign(:search, Map.get(params, "search", ""))
          |> assign(:run_filters, opts)
          |> assign(:pagination, pagination)
          |> assign(:remaining_params, remaining)
          |> load_runs()

        {:noreply, socket}
      else
        default_params = with_default_date_range(params, socket.assigns.time_zone)
        {:noreply, push_patch(socket, to: runs_path(socket.assigns.base_path, default_params))}
      end
    end

    @impl true
    def handle_event("search", %{"search" => term}, socket) when is_binary(term) do
      if String.trim(term) == socket.assigns.search do
        {:noreply, load_runs(socket)}
      else
        params =
          Serializer.to_params(socket.assigns.livefilter.filters) |> Map.put("search", term)

        patch_filters(socket, params)
      end
    end

    def handle_event("clear_search", _, socket),
      do: handle_event("search", %{"search" => ""}, socket)

    @impl true
    def handle_info({:livefilter, :updated, params}, socket), do: patch_filters(socket, params)

    def handle_info(
          {:livefilter, :page_changed, pagination_params},
          %{assigns: %{remaining_params: remaining_params, livefilter: %{filters: filters}}} =
            socket
        ) do
      filter_params = Serializer.to_params(filters)
      all_params = Map.merge(remaining_params, filter_params) |> Map.merge(pagination_params)

      {:noreply, push_patch(socket, to: runs_path(socket.assigns.base_path, all_params))}
    end

    def handle_info(:refresh, socket) do
      {:noreply, socket |> refresh_runs() |> LiveHelpers.schedule_refresh()}
    end

    def handle_info({:pgflow, _run_id, {event, _}}, socket)
        when event in [:run_started, :run_completed, :run_failed],
        do: {:noreply, refresh_runs(socket)}

    def handle_info(_, socket), do: {:noreply, socket}

    @impl true
    def handle_async(:load_runs, {:ok, loaded}, socket), do: {:noreply, assign(socket, loaded)}

    # `load_runs/1` cancelled this search and already replaced it.
    def handle_async(:load_runs, {:exit, {:shutdown, :cancel}}, socket), do: {:noreply, socket}

    def handle_async(:load_runs, {:exit, _reason}, socket) do
      failed = load_failed(socket.assigns.pagination, "The search failed. See the server logs.")
      {:noreply, assign(socket, failed)}
    end

    defp patch_filters(socket, params) do
      all_params =
        socket.assigns.remaining_params
        |> Map.merge(params)
        |> Map.merge(%{"limit" => to_string(socket.assigns.pagination.limit), "offset" => "0"})

      {:noreply, push_patch(socket, to: runs_path(socket.assigns.base_path, all_params))}
    end

    defp refresh_runs(%{assigns: %{search: ""}} = socket), do: load_runs(socket)
    defp refresh_runs(socket), do: socket

    defp load_flows_and_jobs(socket) do
      {:ok, flows} = Definitions.list_flows(socket.assigns.repo)
      {:ok, jobs} = Definitions.list_jobs(socket.assigns.repo)

      # Crons only fill in a filter, so the page still works when they cannot be read.
      crons =
        case Definitions.list_crons(socket.assigns.repo) do
          {:ok, crons} -> crons
          {:error, _} -> []
        end

      socket
      |> assign(:flows, flows)
      |> assign(:jobs, jobs)
      |> assign(:crons, crons)
    end

    # Searches can be slow, so they wait for the socket and run outside the LiveView
    # process. A newer load cancels the previous one along with its database query.
    defp load_runs(socket) do
      %{repo: repo, pagination: page, config: config, run_filters: filters, search: search} =
        socket.assigns

      opts = filters ++ [search: search, timeout: config[:query_timeout] || 10_000]
      socket = cancel_async(socket, :load_runs)

      if search != "" do
        # `start_async/3` does nothing until the socket is connected.
        socket
        |> assign(searching: true, load_error: nil)
        |> start_async(:load_runs, fn -> fetch_runs(repo, opts, page) end)
      else
        assign(socket, fetch_runs(repo, opts, page))
      end
    end

    defp fetch_runs(repo, opts, page) do
      {:ok, total} = Runs.count(repo, opts)
      runs = list_page(repo, opts, page, total)

      [
        runs: runs,
        pagination: Pagination.with_total(page, total),
        load_error: nil,
        searching: false
      ]
    rescue
      DBConnection.ConnectionError ->
        load_timed_out(page)

      error in Postgrex.Error ->
        if match?(%{code: :query_canceled}, error.postgres),
          do: load_timed_out(page),
          else: reraise(error, __STACKTRACE__)
    end

    defp list_page(_repo, _opts, _page, 0), do: []

    defp list_page(repo, opts, page, _total) do
      {:ok, runs} = Runs.list(repo, opts ++ [offset: page.offset, limit: page.limit])
      runs
    end

    defp load_timed_out(page) do
      load_failed(
        page,
        "The runs query timed out or lost its connection. Narrow the date range or try again."
      )
    end

    defp load_failed(page, message) do
      [
        runs: [],
        pagination: Pagination.with_total(page, 0),
        load_error: message,
        searching: false
      ]
    end

    @doc """
    Converts active LiveFilter values into options accepted by `PgFlow.Runs`.

    Started-at ranges may include either or both endpoints.
    """
    @spec operational_filters([Filter.t()]) :: keyword()
    def operational_filters(filters) do
      Enum.reduce(filters, [], fn
        %Filter{field: field, operator: operator, value: value}, opts
        when field in [:flow_type, :flow_slug, :status] ->
          put_selection(opts, field, operator, selected_values(value))

        %Filter{field: :started_at, value: {started_after, started_before}}, opts ->
          opts
          |> put_datetime_filter(:started_after, started_after, :start)
          |> put_datetime_filter(:started_before, started_before, :end)

        _filter, opts ->
          opts
      end)
    end

    defp put_selection(opts, field, operator, value) when operator in [:eq, :in],
      do: Keyword.put(opts, field, value)

    defp put_selection(opts, field, operator, value) when operator in [:neq, :not_in],
      do: Keyword.put(opts, field, {:not, value})

    defp put_selection(opts, _field, _operator, _value), do: opts

    # `in.()` parses to [""], which selects nothing.
    defp selected_values(values) when is_list(values), do: Enum.reject(values, &(&1 == ""))
    defp selected_values(value), do: value

    defp put_datetime_filter(opts, _field, nil, _bound), do: opts

    defp put_datetime_filter(opts, field, value, bound) do
      case parse_datetime(value, bound) do
        {:ok, datetime} -> Keyword.put(opts, field, datetime)
        :error -> opts
      end
    end

    defp parse_datetime(%DateTime{} = value, _bound), do: {:ok, value}

    defp parse_datetime(value, bound) when is_binary(value) do
      case DateTime.from_iso8601(value) do
        {:ok, %DateTime{year: year} = datetime, _offset} when year in @years -> {:ok, datetime}
        _invalid -> parse_utc_date(value, bound)
      end
    end

    defp parse_utc_date(value, bound) do
      case Date.from_iso8601(value) do
        {:ok, %Date{year: year} = date} when year in @years ->
          {start_of_day, end_of_day} =
            date
            |> DateTime.new!(~T[00:00:00], "Etc/UTC")
            |> LiveHelpers.local_day_bounds("Etc/UTC")

          {:ok, if(bound == :start, do: start_of_day, else: end_of_day)}

        _invalid ->
          :error
      end
    end

    defp clean_params(params) do
      params = Map.filter(params, fn {_key, value} -> text_param?(value) end)

      case String.trim(Map.get(params, "search", "")) do
        "" -> Map.delete(params, "search")
        term -> Map.put(params, "search", term)
      end
    end

    # PostgreSQL text can hold neither invalid UTF-8 nor a NUL byte.
    defp text_param?(value),
      do: is_binary(value) and String.valid?(value) and not String.contains?(value, <<0>>)

    defp runs_path(base_path, params) do
      "#{base_path}/runs?#{URI.encode_query(clean_params(params))}"
    end

    # Replaces only the date range; every other filter, sort, and pagination param is kept.
    defp with_default_date_range(params, time_zone) do
      default_params = default_date_params(time_zone)

      default_params
      |> Map.merge(params)
      |> Map.put("and", default_params["and"])
    end

    defp default_date_params(time_zone) do
      {start_of_day, end_of_day} =
        LiveHelpers.local_day_bounds(DateTime.utc_now(), time_zone)

      %{
        "and" =>
          "(started_at.gte.#{DateTime.to_iso8601(start_of_day)},started_at.lte.#{DateTime.to_iso8601(end_of_day)})",
        "limit" => "50",
        "offset" => "0"
      }
    end

    @impl true
    def render(assigns) do
      ~H"""
      <Layouts.dashboard_layout current_page={:runs} base_path={@base_path}>
        <Layouts.page_header title="Runs" subtitle="All workflow executions" />

        <div class="mb-6 bg-white dark:bg-slate-800 rounded-lg border border-slate-200 dark:border-slate-700 p-4">
          <form id="runs-search" role="search" phx-change="search" phx-submit="search" class="mb-3 flex items-center gap-2">
            <input
              type="search"
              name="search"
              aria-label="Search runs"
              placeholder="Search ID, error, flow, step or run payload"
              value={@search}
              phx-debounce="300"
              class="min-w-0 flex-1 rounded-md border border-slate-300 dark:border-slate-600 bg-transparent px-3 py-2 text-sm dark:text-slate-100"
            />
            <button :if={@search != ""} type="button" phx-click="clear_search" class="text-sm text-purple-700 dark:text-purple-300">
              Clear search
            </button>
          </form>
          <LiveFilter.bar filter={@livefilter} />
          <p :if={@search != ""} class="mt-2 text-xs text-slate-500 dark:text-slate-400">
            Live updates paused. Press Enter to refresh search results.
            <span :if={!@run_filters[:started_after]} id="runs-search-window">
              Without a start date, search covers only the 24 hours before the end date.
            </span>
          </p>
        </div>

        <p :if={@load_error} role="alert" class="text-sm text-rose-700 dark:text-rose-300">{@load_error}</p>
        <div :if={!@load_error} class="bg-white dark:bg-slate-800 rounded-lg border border-slate-200 dark:border-slate-700 overflow-hidden">
          <div class="px-4 py-2 border-b border-slate-200 dark:border-slate-700 bg-slate-50 dark:bg-slate-800/50 flex items-center justify-between">
            <span class="text-sm text-slate-500 dark:text-slate-400">
              {if @searching,
                do: "Searching…",
                else: "Showing #{length(@runs)} of #{@pagination.total_count} runs"}
            </span>
          </div>
          <div class="overflow-x-auto">
            <table class="min-w-full divide-y divide-slate-200 dark:divide-slate-700">
              <thead class="bg-slate-50 dark:bg-slate-800/50">
                <tr>
                  <th class="px-4 py-3 text-left text-xs font-medium text-slate-500 dark:text-slate-400 uppercase">Run ID</th>
                  <th class="px-4 py-3 text-left text-xs font-medium text-slate-500 dark:text-slate-400 uppercase">Queue</th>
                  <th class="px-4 py-3 text-left text-xs font-medium text-slate-500 dark:text-slate-400 uppercase">Status</th>
                  <th class="px-4 py-3 text-left text-xs font-medium text-slate-500 dark:text-slate-400 uppercase">Progress</th>
                  <th class="px-4 py-3 text-left text-xs font-medium text-slate-500 dark:text-slate-400 uppercase">Duration</th>
                  <th class="px-4 py-3 text-left text-xs font-medium text-slate-500 dark:text-slate-400 uppercase">Started</th>
                </tr>
              </thead>
              <tbody class="divide-y divide-slate-200 dark:divide-slate-700">
                <tr :if={@runs == [] and !@searching} id="runs-empty">
                  <td colspan="6" class="px-4 py-8 text-center text-slate-500 dark:text-slate-400">
                    {if @search == "",
                      do: "No runs found",
                      else: "No runs match this search in the selected Started range"}
                  </td>
                </tr>
                <tr
                  :for={run <- @runs}
                  id={"run-#{run.run_id}"}
                  class="hover:bg-slate-50 dark:hover:bg-slate-700/50"
                >
                  <td class="px-4 py-3">
                    <.link
                      navigate={"#{@base_path}/runs/#{run.run_id}"}
                      class="text-sm font-mono text-purple-600 hover:text-purple-700 dark:text-purple-400"
                    >
                      {LiveHelpers.short_id(run.run_id)}
                    </.link>
                  </td>
                  <td class="px-4 py-3">
                    <div class="flex items-center gap-2">
                      <span class="text-sm text-slate-700 dark:text-slate-300">{run.flow_slug}</span>
                      <TypeBadge.type_badge type={run.flow_type} />
                    </div>
                    <p
                      :if={Map.get(run, :error_message)}
                      title={PgFlow.Logger.truncate_error(run.error_message)}
                      class={[
                        "mt-1 max-w-xs lg:max-w-md truncate font-mono text-xs",
                        run.status == "failed" && "text-rose-600 dark:text-rose-400",
                        run.status != "failed" && "text-amber-700 dark:text-amber-400"
                      ]}
                    >
                      {PgFlow.Logger.truncate_error(run.error_message)}
                    </p>
                  </td>
                  <td class="px-4 py-3">
                    <StatusBadge.status_badge
                      status={run.status}
                      size={:sm}
                      pulse={run.status == "started"}
                    />
                  </td>
                  <td class="px-4 py-3 w-32">
                    <%= if run.flow_type in ["job", "cron"] do %>
                      <span class="text-sm text-slate-400 dark:text-slate-500">—</span>
                    <% else %>
                      <ProgressBar.progress_bar
                        progress={run.progress_percent}
                        completed={run.completed_steps}
                        total={run.total_steps}
                        failed={run.failed_steps}
                        skipped={run.skipped_steps}
                        size={:sm}
                      />
                    <% end %>
                  </td>
                  <td class="px-4 py-3 text-sm text-slate-500 dark:text-slate-400">
                    {LiveHelpers.format_duration(run.duration_ms)}
                  </td>
                  <td class="px-4 py-3 text-sm text-slate-500 dark:text-slate-400">
                    {LiveHelpers.format_timestamp(run.started_at, @time_zone)}
                  </td>
                </tr>
              </tbody>
            </table>
          </div>

          <div
            :if={!@searching}
            class="px-4 py-3 border-t border-slate-200 dark:border-slate-700 bg-slate-50 dark:bg-slate-800/50"
          >
            <LiveFilter.paginator pagination={@pagination} />
          </div>
        </div>
      </Layouts.dashboard_layout>
      """
    end
  end
end
