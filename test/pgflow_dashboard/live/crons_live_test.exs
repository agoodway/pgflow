defmodule PgFlowDashboard.Live.CronsLiveTest do
  use PgFlow.IntegrationCase

  import Phoenix.LiveViewTest

  alias PgFlow.Cron.Backend
  alias PgFlowDashboard.Live.CronsLive.{Index, Show}
  alias Phoenix.LiveView.{Lifecycle, Socket}

  @moduletag :integration
  @session %{"pgflow_dashboard_config" => [repo: TestRepo, time_zone: "Etc/UTC"]}

  setup do
    previous = Backend.get_cached(TestRepo)
    Backend.put_cached(TestRepo, :elixir)

    on_exit(fn ->
      if previous,
        do: Backend.put_cached(TestRepo, previous),
        else: Backend.clear_cached(TestRepo)
    end)

    create_flow("dashboard_cron")

    TestRepo.query!(
      "SELECT pgflow.schedule_cron('dashboard_cron', '0 * * * *', '{}', 'Etc/UTC', 'elixir')"
    )

    :ok
  end

  test "shows the active backend and schedule on the list and the same schedule on the detail page" do
    assert {:ok, index} = Index.mount(%{}, @session, socket())
    html = render_component(&Index.render/1, index.assigns)
    assert html =~ "Elixir"
    assert html =~ "dashboard_cron"
    assert html =~ "Hourly"

    assert {:ok, show} = Show.mount(%{"id" => "dashboard_cron"}, @session, socket())
    html = render_component(&Show.render/1, show.assigns)
    assert html =~ "dashboard_cron"
    assert html =~ "Hourly"

    Backend.put_cached(TestRepo, :disabled)
    assert {:noreply, redirected} = Show.handle_info(:refresh, show)
    assert {:live, :redirect, %{to: "/pgflow/crons"}} = redirected.redirected
  end

  test "lists only the selected backend's schedules" do
    create_flow("dashboard_pg_cron")
    TestRepo.query!("SELECT cron.schedule('pgflow:dashboard_pg_cron', '0 * * * *', 'SELECT 1')")

    for {backend, subtitle, shown} <- [
          {:elixir, "· Elixir", ["dashboard_cron"]},
          {:pg_cron, "· pg_cron", ["dashboard_pg_cron"]},
          {:disabled, "disabled on this node", []}
        ] do
      Backend.put_cached(TestRepo, backend)
      assert {:ok, index} = Index.mount(%{}, @session, socket())
      html = render_component(&Index.render/1, index.assigns)
      assert html =~ subtitle

      for slug <- ["dashboard_cron", "dashboard_pg_cron"],
          do: assert(html =~ "/crons/#{slug}" == slug in shown)
    end
  end

  test "the detail page stays open and recovers when the schedule cannot be read" do
    {:error, failed} =
      TestRepo.transaction(fn ->
        TestRepo.query!("ALTER TABLE pgflow.cron_schedules RENAME TO unavailable_schedules")
        assert {:ok, failed} = Show.mount(%{"id" => "dashboard_cron"}, @session, socket())
        TestRepo.rollback(failed)
      end)

    assert is_nil(failed.redirected)
    assert render_component(&Show.render/1, failed.assigns) =~ "Unable to load this schedule"
    assert {:noreply, recovered} = Show.handle_info(:refresh, failed)
    assert render_component(&Show.render/1, recovered.assigns) =~ "Hourly"
  end

  test "reports a failed count and recovers on the next refresh" do
    {:error, socket} =
      TestRepo.transaction(fn ->
        TestRepo.query!("ALTER TABLE pgflow.cron_schedules RENAME TO unavailable_schedules")
        assert {:ok, failed} = Index.mount(%{}, @session, socket())
        TestRepo.rollback(failed)
      end)

    assert render_component(&Index.render/1, socket.assigns) =~ "Unable to load schedules"
    assert {:noreply, recovered} = Index.handle_info(:refresh, socket)
    assert is_nil(recovered.assigns.cron_error)
    assert render_component(&Index.render/1, recovered.assigns) =~ "dashboard_cron"
  end

  test "pagination recovers after a failed list query and preserves loaded pages on refresh" do
    TestRepo.query!("""
    WITH scheduled AS (
      INSERT INTO pgflow.flows (flow_slug)
      SELECT 'extra_' || n FROM generate_series(1, 50) n
      RETURNING flow_slug
    )
    INSERT INTO pgflow.cron_schedules (flow_slug, cron_expression)
    SELECT flow_slug, '0 * * * *' FROM scheduled
    """)

    assert {:ok, first} = Index.mount(%{}, @session, socket())
    assert first.assigns.has_more
    assert first.assigns.crons_count == 50

    {:error, failed} =
      TestRepo.transaction(fn ->
        TestRepo.query!("ALTER TABLE pgflow.cron_schedules RENAME TO unavailable_schedules")
        assert {:noreply, failed} = Index.handle_event("load_more", %{}, first)
        TestRepo.rollback(failed)
      end)

    assert failed.assigns.cron_error
    assert {:noreply, recovered} = Index.handle_info(:refresh, failed)
    assert {:noreply, second} = Index.handle_event("load_more", %{}, recovered)
    assert second.assigns.crons_count == 51
    refute second.assigns.has_more
    assert {:noreply, refreshed} = Index.handle_info(:refresh, second)
    assert refreshed.assigns.crons_count == 51
  end

  defp socket, do: %Socket{private: %{lifecycle: %Lifecycle{}}}
end
