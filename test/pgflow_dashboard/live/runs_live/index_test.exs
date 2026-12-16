defmodule PgFlowDashboard.Live.RunsLive.IndexTest do
  use ExUnit.Case, async: true

  import Phoenix.LiveViewTest

  alias LiveFilter.{Filter, Pagination}
  alias PgFlow.RunSummary
  alias PgFlowDashboard.Live.RunsLive.Index

  @lower_bound ~U[2026-08-28 12:00:00.000000Z]
  @upper_bound ~U[2026-08-28 13:00:00.000000Z]

  test "preserves either endpoint of a half-open started-at range" do
    config = LiveFilter.datetime_range(:started_at)

    lower_only =
      Filter.new(config, :gte_lte, {DateTime.to_iso8601(@lower_bound), nil})

    upper_only =
      Filter.new(config, :gte_lte, {nil, DateTime.to_iso8601(@upper_bound)})

    assert Index.operational_filters([lower_only]) == [started_after: @lower_bound]
    assert Index.operational_filters([upper_only]) == [started_before: @upper_bound]
  end

  describe "operational_filters/1 with list values" do
    test "passes in-lists through for status, queue, and type" do
      filters =
        for {field, values} <- [
              status: ["completed", "failed"],
              flow_slug: ["a", "b"],
              flow_type: ["flow", "job"]
            ] do
          Filter.new(LiveFilter.select(field, options: []), :in, values)
        end

      assert Index.operational_filters(filters) ==
               [
                 flow_type: ["flow", "job"],
                 flow_slug: ["a", "b"],
                 status: ["completed", "failed"]
               ]
    end

    test "treats an empty in-list as matching nothing" do
      # `status=in.()` parses to [""]
      for values <- [[""], []] do
        filter = Filter.new(LiveFilter.select(:status, options: []), :in, values)
        assert Index.operational_filters([filter]) == [status: []]
      end
    end
  end

  describe "operational_filters/1 with started-at values that are not full timestamps" do
    setup do
      {:ok, config: LiveFilter.datetime_range(:started_at)}
    end

    test "ignores unparseable endpoints", %{config: config} do
      filter = Filter.new(config, :gte_lte, {"garbage", "also garbage"})
      assert Index.operational_filters([filter]) == []
    end

    test "keeps the valid endpoint when the other is unparseable", %{config: config} do
      filter = Filter.new(config, :gte_lte, {"garbage", DateTime.to_iso8601(@upper_bound)})
      assert Index.operational_filters([filter]) == [started_before: @upper_bound]
    end

    test "reads a date-only value as the start of that UTC day for gte and its end for lte",
         %{config: config} do
      filter = Filter.new(config, :gte_lte, {"2026-11-18", "2026-11-18"})

      opts = Index.operational_filters([filter])

      assert opts[:started_after] == ~U[2026-11-18 00:00:00Z]
      assert opts[:started_before] == ~U[2026-11-18 23:59:59.999999Z]
    end
  end

  describe "operational_filters/1 honors the filter operator" do
    defp select_filter(field, operator, value),
      do: Filter.new(LiveFilter.select(field, options: []), operator, value)

    test "eq and in include" do
      assert Index.operational_filters([select_filter(:status, :eq, "failed")]) == [
               status: "failed"
             ]

      assert Index.operational_filters([select_filter(:flow_slug, :in, ["a", "b"])]) ==
               [flow_slug: ["a", "b"]]
    end

    test "neq and not_in exclude" do
      assert Index.operational_filters([select_filter(:status, :neq, "failed")]) ==
               [status: {:not, "failed"}]

      assert Index.operational_filters([select_filter(:flow_type, :not_in, ["job"])]) ==
               [flow_type: {:not, ["job"]}]
    end

    test "an empty not_in excludes nothing" do
      for values <- [[""], []] do
        assert Index.operational_filters([select_filter(:status, :not_in, values)]) ==
                 [status: {:not, []}]
      end
    end

    test "other operators are ignored instead of misapplied" do
      for operator <- [:like, :ilike, :is_null, :gt] do
        assert Index.operational_filters([select_filter(:status, operator, "failed")]) == []
      end
    end
  end

  describe "render/1" do
    test "shortens long error previews" do
      run = summary("verbose_flow", "failed", String.duplicate("x", 5_000))
      row = [run] |> render_runs() |> run_row(run)

      assert row =~ String.duplicate("x", 100)
      refute row =~ String.duplicate("x", 201)
    end

    test "shows each error preview only on its own run" do
      failed = summary("billing_flow", "failed", "Card declined by gateway")
      retrying = summary("webhook_flow", "started", "Upstream 503 retrying")
      clean = summary("healthy_flow", "completed", nil)

      html = render_runs([failed, retrying, clean])

      for run <- [failed, retrying] do
        row = run_row(html, run)
        assert row =~ ~s(title="#{run.error_message}")
        assert row =~ ~r/>\s*#{Regex.escape(run.error_message)}\s*</
      end

      clean_row = run_row(html, clean)
      assert clean_row =~ "healthy_flow"
      refute clean_row =~ failed.error_message
      refute clean_row =~ retrying.error_message
    end
  end

  defp render_runs(runs) do
    render_component(&Index.render/1,
      base_path: "/pgflow",
      time_zone: "UTC",
      runs: runs,
      run_filters: [],
      pagination: Pagination.with_total(%Pagination{limit: 50, offset: 0}, length(runs)),
      search: "",
      searching: false,
      load_error: nil,
      livefilter: %{id: "test-runs-filter", config: [], filters: [], context: %{}}
    )
  end

  defp run_row(html, run) do
    assert [_, row] = Regex.run(~r/<tr[^>]*id="run-#{run.run_id}"[^>]*>(.*?)<\/tr>/s, html)
    row
  end

  defp summary(slug, status, message) do
    RunSummary.new(%{
      run_id: Ecto.UUID.generate(),
      flow_slug: slug,
      flow_type: "flow",
      status: status,
      input: %{},
      output: nil,
      started_at: @lower_bound,
      completed_at: if(status == "completed", do: @upper_bound),
      duration_ms: Decimal.new(120),
      total_steps: 1,
      completed_steps: if(status == "completed", do: 1, else: 0),
      failed_steps: if(status == "failed", do: 1, else: 0),
      skipped_steps: 0,
      progress_percent: Decimal.new(if(status == "completed", do: 100, else: 0)),
      error_message: message
    })
  end
end
