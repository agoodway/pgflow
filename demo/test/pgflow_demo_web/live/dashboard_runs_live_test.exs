defmodule PgflowDemoWeb.DashboardRunsLiveTest do
  use PgflowDemo.ScenarioCase, async: false

  import Phoenix.ConnTest
  import Phoenix.LiveViewTest

  @endpoint PgflowDemoWeb.Endpoint
  @moduletag :integration
  @moduletag :integration_sandbox

  setup_all do
    setup_integration_sandbox()
    :ok
  end

  test "dashboard search finds runs by ID, reports no matches and clears" do
    {:ok, run_id} = PgflowDemo.ScenarioRunner.start("recovery", "blocked_handler")
    row = "#run-#{run_id}"

    query = URI.encode_query(%{"and" => "(started_at.gte.2020-01-01)", "search" => run_id})
    {:ok, view, html} = live(build_conn(), "/pgflow/runs?#{query}")

    assert html =~ "Searching…"
    render_async(view, 10_000)
    assert has_element?(view, row)

    view |> form("#runs-search", search: "no such run") |> render_change()
    render_async(view, 10_000)
    assert has_element?(view, "#runs-empty")
    refute has_element?(view, row)

    view |> element("button", "Clear search") |> render_click()
    assert has_element?(view, row)

    {:ok, detail, _html} = live(build_conn(), "/pgflow/runs/#{run_id}?step=missing")
    render_keydown(detail, "handle_keydown", %{"key" => "j"})
    assert render(detail) =~ run_id
  end
end
