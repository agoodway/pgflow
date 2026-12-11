defmodule PgFlowDashboard.Live.UrlParamsTest do
  use PgFlow.IntegrationCase

  import Phoenix.LiveViewTest, only: [render_component: 2]

  alias PgFlowDashboard.Live.RunsLive
  alias PgFlowDashboard.Live.WorkersLive
  alias Phoenix.LiveView.Socket
  alias Plug.Conn.Query

  @session %{
    "base_path" => "/pgflow",
    "pgflow_dashboard_config" => [
      repo: PgFlow.TestRepo,
      pubsub: nil,
      time_zone: "UTC",
      refresh_interval: 60_000,
      enable_pubsub: false
    ]
  }

  @socket %Socket{private: %{lifecycle: %Phoenix.LiveView.Lifecycle{}, live_temp: %{}}}
  @day "and=(started_at.gte.2026-11-18T00:00:00Z,started_at.lte.2026-11-18T23:59:59Z)"

  defmodule TimeoutRepo do
    def one(_query, opts) do
      send(self(), {:count_timeout, opts[:timeout]})
      1
    end

    def all(_query, opts) do
      send(self(), {:list_timeout, opts[:timeout]})

      raise Postgrex.Error,
        postgres: %{code: "57014", severity: "ERROR", message: "statement timeout"}
    end
  end

  describe "RunsLive.Index.handle_params/3" do
    test "applies the configured timeout to both queries and offers recovery on timeout" do
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)
      socket = Phoenix.Component.assign(socket, repo: TimeoutRepo, config: [query_timeout: 1234])
      params = Map.put(Query.decode(@day), "search", "timeout")
      {:noreply, loaded} = RunsLive.Index.handle_params(params, "/", socket)
      assert_received {:count_timeout, 1234}
      assert_received {:list_timeout, 1234}
      assert render_component(&RunsLive.Index.render/1, loaded.assigns) =~ "timed out"
    end

    test "default-range redirect preserves every other filter, sort, and pagination param" do
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)

      for query <- [
            "status=completed",
            "status=completed&flow_slug=in.(a,b)&flow_type=flow&order=started_at.asc&limit=25&offset=50"
          ] do
        original = Query.decode(query)

        assert {:noreply, %Socket{redirected: {:live, :patch, %{to: to}}}} =
                 RunsLive.Index.handle_params(original, "/", socket)

        %URI{path: "/pgflow/runs", query: redirected_query} = URI.parse(to)
        redirected = Query.decode(redirected_query)

        assert redirected["and"] =~ ~r/^\(started_at\.gte\..+,started_at\.lte\..+\)$/

        for {key, value} <- Map.delete(original, "and") do
          assert redirected[key] == value, "dropped #{key} for #{query}"
        end
      end
    end

    test "default-range redirect still applies default pagination when none given" do
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)

      assert {:noreply, %Socket{redirected: {:live, :patch, %{to: to}}}} =
               RunsLive.Index.handle_params(%{"status" => "completed"}, "/", socket)

      redirected = to |> URI.parse() |> Map.fetch!(:query) |> Query.decode()
      assert %{"limit" => "50", "offset" => "0", "status" => "completed"} = redirected
    end

    test "never crashes on hostile or malformed URL params" do
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)

      for query <- [
            "status=in.(completed,failed)&#{@day}",
            "status=in.()&#{@day}",
            "flow_slug=in.(a,b)&#{@day}",
            "flow_slug=in.()&#{@day}",
            "flow_type=in.(flow,job)&#{@day}",
            "status=garbage&#{@day}",
            "and=(started_at.gte.garbage,started_at.lte.garbage)",
            "and=(started_at.gte.garbage,started_at.lte.2026-11-18T23:59:59Z)",
            "and=(started_at.gte.2026-11-18,started_at.lte.2026-11-18)",
            "and[]=x",
            "search[]=x",
            "filter[search]=term",
            "ignored[deep][]=x&search=valid",
            "search[]=x&#{@day}",
            "status[]=completed&#{@day}",
            "limit=abc&offset=-5&#{@day}",
            "limit=99999&offset=zzz&#{@day}",
            "order=bogus&#{@day}"
          ] do
        params = Query.decode(query)

        assert {:noreply, %Socket{}} = RunsLive.Index.handle_params(params, "/", socket),
               "crashed on #{query}"
      end
    end

    test "search defaults to Today, preserving the term, and honors a historical range" do
      create_flow("search_old_flow")
      add_step("search_old_flow", "work")
      old_run_id = start_flow_run("search_old_flow", %{"ticket" => "OLD-TICKET-909"})

      TestRepo.update_all(from(r in PgFlow.Schema.Run, where: r.run_id == ^old_run_id),
        set: [started_at: ~U[2020-01-15 12:00:00.000000Z]]
      )

      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)
      params = %{"search" => "OLD-TICKET-909", "filter" => %{"search" => "bad"}}

      assert {:noreply, %Socket{redirected: {:live, :patch, %{to: to}}}} =
               RunsLive.Index.handle_params(params, "/", socket)

      today = Query.decode(URI.parse(to).query)
      assert today["search"] == "OLD-TICKET-909"
      refute Map.has_key?(today, "filter")

      assert {:noreply, %Socket{assigns: %{runs: []}}} =
               RunsLive.Index.handle_params(today, "/", socket)

      past = Map.put(today, "and", "(started_at.gte.2020-01-15,started_at.lte.2020-01-15)")

      assert {:noreply, %Socket{assigns: %{runs: [%{run_id: ^old_run_id}]}}} =
               RunsLive.Index.handle_params(past, "/", socket)
    end

    test "redirects to default Today range and drops blank search params" do
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)

      for blank <- ["", "   "] do
        assert {:noreply, %Socket{redirected: {:live, :patch, %{to: to}}}} =
                 RunsLive.Index.handle_params(%{"search" => blank}, "/", socket)

        redirected = to |> URI.parse() |> Map.fetch!(:query) |> Query.decode()
        assert redirected["and"] =~ ~r/^\(started_at\.gte\..+,started_at\.lte\..+\)$/
        refute Map.has_key?(redirected, "search")
      end
    end

    test "PostgREST-like terms are literal search text" do
      create_flow("literal_search")
      add_step("literal_search", "work")
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)
      start_flow_run("literal_search", %{"text" => "foo maybe a b bar"})

      for term <- ["eq.foo", "is.maybe", "in.(a,b)", "not.ilike.*bar*"] do
        id = start_flow_run("literal_search", %{"text" => term})
        params = %{"search" => term, "and" => "(started_at.gte.2020-01-01)"}

        assert {:noreply, %Socket{assigns: %{runs: [%{run_id: ^id}]}}} =
                 RunsLive.Index.handle_params(params, "/", socket)
      end
    end

    test "Enter submits a labeled search, preserves filters and resets pagination; clear is tabbable" do
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)
      params = Query.decode("status=eq.failed&offset=50&#{@day}")
      {:noreply, loaded} = RunsLive.Index.handle_params(params, "/", socket)
      html = render_component(&RunsLive.Index.render/1, loaded.assigns)
      assert html =~ ~r/<form[^>]*phx-submit="search"[^>]*>.*?<input[^>]*name="search"/s
      assert html =~ ~s(aria-label="Search runs")
      term = "50% & #1 + timeout"

      assert {:noreply, %Socket{redirected: {:live, :patch, %{to: to}}}} =
               RunsLive.Index.handle_event("search", %{"search" => term}, loaded)

      assert %URI{path: "/pgflow/runs", query: query, fragment: nil} = URI.parse(to)
      searched = Query.decode(query)
      assert %{"search" => ^term, "status" => "eq.failed", "offset" => "0"} = searched
      assert searched["and"] == params["and"]
      {:noreply, loaded} = RunsLive.Index.handle_params(searched, "/", socket)
      html = render_component(&RunsLive.Index.render/1, loaded.assigns)
      assert html =~ ~r/<button(?![^>]*tabindex="-1")[^>]*phx-click="clear_search"[^>]*>/

      assert {:noreply, %Socket{redirected: {:live, :patch, %{to: cleared}}}} =
               RunsLive.Index.handle_event("clear_search", %{}, loaded)

      assert Query.decode(URI.parse(cleared).query) == Map.delete(searched, "search")
    end

    test "filter changes and pagination round-trip special search characters" do
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)
      term = "50% & #1 + timeout"
      params = Map.put(Query.decode(@day), "search", term)
      {:noreply, loaded} = RunsLive.Index.handle_params(params, "/", socket)

      for {action, changes} <- [
            {:updated, %{"status" => "eq.failed"}},
            {:page_changed, %{"offset" => "50"}}
          ] do
        assert {:noreply, %Socket{redirected: {:live, :patch, %{to: to}}}} =
                 RunsLive.Index.handle_info({:livefilter, action, changes}, loaded)

        assert %URI{path: "/pgflow/runs", query: query, fragment: nil} = URI.parse(to)
        decoded = Query.decode(query)
        assert decoded["search"] == term
        assert Map.take(decoded, Map.keys(changes)) == changes
      end
    end

    test "polling and broadcasts pause during search and resume for a blank term" do
      create_flow("snapshot_flow")
      add_step("snapshot_flow", "work")
      {:ok, socket} = RunsLive.Index.mount(%{}, @session, @socket)
      params = %{"search" => "  snapshot_flow  ", "and" => "(started_at.gte.2020-01-01)"}
      {:noreply, searching} = RunsLive.Index.handle_params(params, "/", socket)
      {:noreply, blank} = RunsLive.Index.handle_params(%{params | "search" => "   "}, "/", socket)
      id = start_flow_run("snapshot_flow", %{})
      {:noreply, refreshed} = RunsLive.Index.handle_params(params, "/", socket)
      assert [%{run_id: ^id}] = refreshed.assigns.runs

      events =
        for event <- [:run_started, :run_completed, :run_failed], do: {:pgflow, id, {event, %{}}}

      for message <- [:refresh | events] do
        assert {:noreply, %Socket{assigns: %{runs: []}}} =
                 RunsLive.Index.handle_info(message, searching)

        assert {:noreply, %Socket{assigns: %{runs: [%{run_id: ^id}]}}} =
                 RunsLive.Index.handle_info(message, blank)
      end
    end
  end

  describe "RunsLive.Show" do
    test "redirects to the runs list for a malformed run id" do
      assert {:ok, %Socket{redirected: {:live, :redirect, %{to: "/pgflow/runs"}}}} =
               RunsLive.Show.mount(%{"id" => "not-a-uuid"}, @session, @socket)
    end

    test "ignores a step param that is not a single slug" do
      create_flow("show_params")
      add_step("show_params", "work")
      run_id = start_flow_run("show_params", %{})

      {:ok, socket} = RunsLive.Show.mount(%{"id" => run_id}, @session, @socket)

      assert {:noreply, %Socket{assigns: %{selected_step: nil}}} =
               RunsLive.Show.handle_params(%{"step" => ["work"]}, "/", socket)

      assert {:noreply, %Socket{assigns: %{selected_step: "work"}}} =
               RunsLive.Show.handle_params(%{"step" => "work"}, "/", socket)
    end

    test "announces the primary error for competing skips, failures and retries" do
      for {id, message} <- PgFlow.RunErrorFixtures.runs_with_errors() do
        {:ok, socket} = RunsLive.Show.mount(%{"id" => id}, @session, @socket)
        html = render_component(&RunsLive.Show.render/1, socket.assigns)

        assert [_, banner] =
                 Regex.run(~r/<div[^>]*id="run-error-banner"[^>]*>(.*?)<\/div>/s, html)

        assert banner =~ message
      end
    end

    test "refreshes the error banner on a skip event using one task and state read" do
      create_flow("show_skip")
      add_step("show_skip", "work")
      id = start_flow_run("show_skip", %{})
      {:ok, socket} = RunsLive.Show.mount(%{"id" => id}, @session, @socket)

      TestRepo.update_all(from(s in PgFlow.Schema.StepState, where: s.run_id == ^id),
        set: [
          status: "skipped",
          skip_reason: "handler_failed",
          skipped_at: DateTime.utc_now(),
          remaining_tasks: nil,
          error_message: "skip error"
        ]
      )

      handler = make_ref()
      event = TestRepo.config()[:telemetry_prefix] ++ [:query]

      :ok =
        :telemetry.attach(
          handler,
          event,
          fn _, _, metadata, pid -> send(pid, {:read, metadata.source}) end,
          self()
        )

      on_exit(fn -> :telemetry.detach(handler) end)

      for message <- [:refresh, {:pgflow, id, {:step_skipped, %{}}}] do
        assert {:noreply, updated} = RunsLive.Show.handle_info(message, socket)
        assert updated.assigns.run.error_message == "skip error"
        assert_received {:read, "step_tasks"}
        assert_received {:read, "step_states"}
        refute_received {:read, "step_tasks"}
        refute_received {:read, "step_states"}
      end
    end

    test "populates run.error_message from state and uncompleted task errors" do
      create_flow("show_errors")
      add_step("show_errors", "work")

      failed_run_id = start_flow_run("show_errors", %{})
      retrying_run_id = start_flow_run("show_errors", %{})
      recovered_run_id = start_flow_run("show_errors", %{})

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'failed', failed_at = created_at, error_message = 'state boom'
        WHERE run_id = $1 AND step_slug = 'work'
        """,
        [Ecto.UUID.dump!(failed_run_id)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_tasks
        SET status = 'queued', error_message = 'retrying task error'
        WHERE run_id = $1 AND step_slug = 'work' AND task_index = 0
        """,
        [Ecto.UUID.dump!(retrying_run_id)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_tasks
        SET status = 'completed', completed_at = queued_at, error_message = 'stale retry error'
        WHERE run_id = $1 AND step_slug = 'work' AND task_index = 0
        """,
        [Ecto.UUID.dump!(recovered_run_id)]
      )

      {:ok, failed_socket} = RunsLive.Show.mount(%{"id" => failed_run_id}, @session, @socket)
      assert failed_socket.assigns.run.error_message == "state boom"

      {:ok, retrying_socket} = RunsLive.Show.mount(%{"id" => retrying_run_id}, @session, @socket)
      assert retrying_socket.assigns.run.error_message == "retrying task error"

      {:ok, recovered_socket} =
        RunsLive.Show.mount(%{"id" => recovered_run_id}, @session, @socket)

      assert recovered_socket.assigns.run.error_message == nil
    end
  end

  describe "definition detail pages" do
    test "redirect to their list for an unknown or unusual slug" do
      for {module, key, list_path} <- [
            {PgFlowDashboard.Live.FlowsLive.Show, "slug", "/pgflow/flows"},
            {PgFlowDashboard.Live.JobsLive.Show, "id", "/pgflow/jobs"},
            {PgFlowDashboard.Live.CronsLive.Show, "id", "/pgflow/crons"},
            {PgFlowDashboard.Live.WorkersLive.Show, "id", "/pgflow/workers"}
          ],
          slug <- ["missing_slug", "Weird Slug; DROP", "not-a-uuid"] do
        assert {:ok, %Socket{redirected: {:live, :redirect, %{to: ^list_path}}}} =
                 module.mount(%{key => slug}, @session, @socket)
      end
    end
  end

  describe "WorkersLive.handle_params/3" do
    test "ignores a health param that is not a single value" do
      {:ok, socket} = WorkersLive.mount(%{}, @session, @socket)

      assert {:noreply, %Socket{assigns: %{health_filter: nil}}} =
               WorkersLive.handle_params(%{"health" => ["healthy"]}, "/", socket)

      assert {:noreply, %Socket{assigns: %{health_filter: "healthy"}}} =
               WorkersLive.handle_params(%{"health" => "healthy"}, "/", socket)
    end
  end
end
