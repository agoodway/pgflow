defmodule PgFlow.RunsTest do
  use PgFlow.IntegrationCase

  alias PgFlow.{RunHistoryCell, Runs, RunSummary}
  alias PgFlow.Schema.{Run, StepState, StepTask}

  describe "get/2 and get_with_states/2" do
    test "return typed runs and reject invalid or missing identifiers" do
      create_flow("run_reads")
      add_step("run_reads", "first")
      run_id = start_flow_run("run_reads", %{"items" => [1, 2]})

      assert {:ok, %Run{run_id: ^run_id, input: %{"items" => [1, 2]}}} =
               Runs.get(TestRepo, run_id)

      assert {:error, :invalid_id} = Runs.get(TestRepo, "not-a-uuid")
      assert {:error, :not_found} = Runs.get(TestRepo, Ecto.UUID.generate())
    end

    test "preloads ordered states with list-valued JSON output" do
      create_flow("run_states")
      add_step("run_states", "zeta")
      add_step("run_states", "alpha")
      run_id = start_flow_run("run_states", %{})

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'completed', remaining_tasks = 0, started_at = created_at,
            completed_at = created_at, output = '[1, 2, 3]'::jsonb
        WHERE run_id = $1 AND step_slug = 'alpha'
        """,
        [Ecto.UUID.dump!(run_id)]
      )

      assert {:ok, %Run{step_states: states}} = Runs.get_with_states(TestRepo, run_id)
      assert Enum.map(states, & &1.step_slug) == ["alpha", "zeta"]
      assert %StepState{output: [1, 2, 3]} = hd(states)

      assert {:error, :invalid_id} = Runs.get_with_states(TestRepo, "not-a-uuid")
      assert {:error, :not_found} = Runs.get_with_states(TestRepo, Ecto.UUID.generate())
    end
  end

  describe "list/2 and count/2" do
    test "return typed summaries and apply flow, status, type, time, and JSON containment filters" do
      create_flow("matching_flow")
      add_step("matching_flow", "work")
      create_flow("other_flow")
      add_step("other_flow", "work")
      TestRepo.query!("UPDATE pgflow.flows SET flow_type = 'job' WHERE flow_slug = 'other_flow'")

      matching_id =
        start_flow_run("matching_flow", %{"tenant" => "acme", "nested" => %{"tier" => 2}})

      completed_id = start_flow_run("matching_flow", %{"tenant" => "acme"})
      job_id = start_flow_run("other_flow", %{"tenant" => "acme"})
      old_id = start_flow_run("matching_flow", %{"tenant" => "old"})

      TestRepo.query!(
        "UPDATE pgflow.runs SET status = 'completed', remaining_steps = 0, completed_at = started_at WHERE run_id = $1",
        [Ecto.UUID.dump!(completed_id)]
      )

      TestRepo.query!(
        "UPDATE pgflow.runs SET started_at = now() - interval '2 hours' WHERE run_id = $1",
        [
          Ecto.UUID.dump!(old_id)
        ]
      )

      assert {:ok, [%RunSummary{run_id: ^matching_id, flow_type: "flow"}]} =
               Runs.list(TestRepo,
                 flow_slug: "matching_flow",
                 status: :started,
                 flow_type: "flow",
                 time_range: :last_hour,
                 input_contains: %{"nested" => %{"tier" => 2}}
               )

      assert {:ok, 1} =
               Runs.count(TestRepo,
                 flow_slug: "matching_flow",
                 status: "completed",
                 input_contains: %{"tenant" => "acme"}
               )

      assert {:ok, [%RunSummary{run_id: ^job_id}]} = Runs.list(TestRepo, flow_type: :job)
    end

    test "accept list values for status, flow slug, and flow type; an empty list matches nothing" do
      create_flow("in_flow_a")
      add_step("in_flow_a", "work")
      create_flow("in_flow_b")
      add_step("in_flow_b", "work")
      TestRepo.query!("UPDATE pgflow.flows SET flow_type = 'job' WHERE flow_slug = 'in_flow_b'")

      started_id = start_flow_run("in_flow_a", %{})
      completed_id = start_flow_run("in_flow_a", %{})
      failed_id = start_flow_run("in_flow_b", %{})

      TestRepo.query!(
        "UPDATE pgflow.runs SET status = 'completed', remaining_steps = 0, completed_at = started_at WHERE run_id = $1",
        [Ecto.UUID.dump!(completed_id)]
      )

      TestRepo.query!(
        "UPDATE pgflow.runs SET status = 'failed', failed_at = started_at WHERE run_id = $1",
        [Ecto.UUID.dump!(failed_id)]
      )

      scope = [flow_slug: ["in_flow_a", "in_flow_b"]]

      assert {:ok, runs} = Runs.list(TestRepo, scope ++ [status: ["completed", :failed]])
      assert runs |> Enum.map(& &1.run_id) |> Enum.sort() == Enum.sort([completed_id, failed_id])
      assert {:ok, 2} = Runs.count(TestRepo, scope ++ [status: ["completed", "failed"]])

      assert {:ok, [%RunSummary{run_id: ^started_id}]} =
               Runs.list(TestRepo, flow_slug: ["in_flow_a"], status: ["started"])

      assert {:ok, [%RunSummary{run_id: ^failed_id}]} =
               Runs.list(TestRepo, scope ++ [flow_type: ["job"]])

      assert {:ok, 3} = Runs.count(TestRepo, scope ++ [flow_type: ["flow", :job]])
      assert {:ok, []} = Runs.list(TestRepo, scope ++ [status: []])
      assert {:ok, 0} = Runs.count(TestRepo, flow_slug: [])
      assert {:ok, 0} = Runs.count(TestRepo, scope ++ [flow_type: []])
    end

    test "exclude values with {:not, value_or_list}; an empty exclusion list excludes nothing" do
      create_flow("not_flow_a")
      add_step("not_flow_a", "work")
      create_flow("not_flow_b")
      add_step("not_flow_b", "work")
      TestRepo.query!("UPDATE pgflow.flows SET flow_type = 'job' WHERE flow_slug = 'not_flow_b'")

      started_id = start_flow_run("not_flow_a", %{})
      failed_id = start_flow_run("not_flow_b", %{})

      TestRepo.query!(
        "UPDATE pgflow.runs SET status = 'failed', failed_at = started_at WHERE run_id = $1",
        [Ecto.UUID.dump!(failed_id)]
      )

      scope = [flow_slug: ["not_flow_a", "not_flow_b"]]

      assert {:ok, [%RunSummary{run_id: ^started_id}]} =
               Runs.list(TestRepo, scope ++ [status: {:not, "failed"}])

      assert {:ok, [%RunSummary{run_id: ^failed_id}]} =
               Runs.list(TestRepo, scope ++ [status: {:not, [:started, "completed"]}])

      assert {:ok, 2} = Runs.count(TestRepo, scope ++ [status: {:not, []}])

      assert {:ok, [%RunSummary{run_id: ^started_id}]} =
               Runs.list(TestRepo, scope ++ [flow_type: {:not, "job"}])

      assert {:ok, [%RunSummary{run_id: ^failed_id}]} =
               Runs.list(TestRepo, flow_slug: {:not, ["not_flow_a"]}, flow_type: ["job"])

      assert {:ok, 2} =
               Runs.count(TestRepo, flow_slug: {:not, "nonexistent"}, flow_type: {:not, []})
    end

    test "uses a deterministic composite cursor when timestamps match" do
      create_flow("cursor_runs")
      add_step("cursor_runs", "work")
      run_ids = Enum.map(1..3, fn index -> start_flow_run("cursor_runs", %{"index" => index}) end)
      timestamp = DateTime.utc_now()

      TestRepo.query!("UPDATE pgflow.runs SET started_at = $1 WHERE flow_slug = 'cursor_runs'", [
        timestamp
      ])

      [first, second, third] = Enum.sort(run_ids, :desc)

      assert {:ok, [%RunSummary{run_id: ^first}, %RunSummary{run_id: ^second}]} =
               Runs.list(TestRepo, flow_slug: "cursor_runs", limit: 2)

      assert {:ok, [%RunSummary{run_id: ^third}]} =
               Runs.list(TestRepo, flow_slug: "cursor_runs", cursor: second, limit: 2)

      assert {:ok, [%RunSummary{run_id: ^second}]} =
               Runs.list(TestRepo, flow_slug: "cursor_runs", offset: 1, limit: 1)

      assert {:error, :invalid_id} = Runs.list(TestRepo, cursor: "bad-cursor")
    end

    test "does not impose a time window unless one is requested" do
      create_flow("all_time_runs")
      add_step("all_time_runs", "work")
      run_id = start_flow_run("all_time_runs", %{"scope" => "all-time"})

      TestRepo.query!(
        "UPDATE pgflow.runs SET started_at = now() - interval '2 days' WHERE run_id = $1",
        [Ecto.UUID.dump!(run_id)]
      )

      assert {:ok, [%RunSummary{run_id: ^run_id}]} =
               Runs.list(TestRepo,
                 flow_slug: "all_time_runs",
                 input_contains: %{"scope" => "all-time"}
               )

      assert {:ok, 1} = Runs.count(TestRepo, flow_slug: "all_time_runs")
      assert {:ok, []} = Runs.list(TestRepo, flow_slug: "all_time_runs", time_range: :last_24h)
    end

    test "uses failed_at to bound failed-run duration" do
      create_flow("failed_duration")
      add_step("failed_duration", "work")
      run_id = start_flow_run("failed_duration", %{})

      TestRepo.query!(
        """
        UPDATE pgflow.runs
        SET status = 'failed', remaining_steps = 0,
            started_at = now() - interval '10 minutes',
            failed_at = now() - interval '5 minutes'
        WHERE run_id = $1
        """,
        [Ecto.UUID.dump!(run_id)]
      )

      assert {:ok, [%RunSummary{duration_ms: duration_ms}]} =
               Runs.list(TestRepo, flow_slug: "failed_duration")

      assert Decimal.compare(duration_ms, Decimal.new(299_000)) in [:eq, :gt]
      assert Decimal.compare(duration_ms, Decimal.new(301_000)) in [:eq, :lt]
    end

    test "started_after takes precedence over the named time range" do
      create_flow("explicit_time")
      add_step("explicit_time", "work")
      run_id = start_flow_run("explicit_time", %{})

      TestRepo.query!(
        "UPDATE pgflow.runs SET started_at = now() - interval '2 hours' WHERE run_id = $1",
        [Ecto.UUID.dump!(run_id)]
      )

      assert {:ok, []} = Runs.list(TestRepo, flow_slug: "explicit_time", time_range: :last_hour)

      assert {:ok, [%RunSummary{run_id: ^run_id}]} =
               Runs.list(TestRepo,
                 flow_slug: "explicit_time",
                 time_range: :last_hour,
                 started_after: DateTime.add(DateTime.utc_now(), -3, :hour)
               )
    end

    test "started_after applies an inclusive lower bound to list and count" do
      create_flow("inclusive_lower_bound")
      add_step("inclusive_lower_bound", "work")
      run_id = start_flow_run("inclusive_lower_bound", %{})
      boundary = ~U[2026-08-28 12:00:00.000000Z]

      TestRepo.query!(
        "UPDATE pgflow.runs SET started_at = $2 WHERE run_id = $1",
        [Ecto.UUID.dump!(run_id), boundary]
      )

      assert {:ok, [%RunSummary{run_id: ^run_id}]} =
               Runs.list(TestRepo,
                 flow_slug: "inclusive_lower_bound",
                 started_after: boundary
               )

      assert {:ok, 1} =
               Runs.count(TestRepo,
                 flow_slug: "inclusive_lower_bound",
                 started_after: boundary
               )

      assert {:ok, []} =
               Runs.list(TestRepo,
                 flow_slug: "inclusive_lower_bound",
                 started_after: DateTime.add(boundary, 1, :second)
               )
    end

    test "started_before applies an inclusive upper bound to list and count" do
      create_flow("bounded_time")
      add_step("bounded_time", "work")
      run_id = start_flow_run("bounded_time", %{})
      boundary = DateTime.add(DateTime.utc_now(), -10, :minute)

      TestRepo.query!(
        "UPDATE pgflow.runs SET started_at = $2 WHERE run_id = $1",
        [Ecto.UUID.dump!(run_id), boundary]
      )

      assert {:ok, [%RunSummary{run_id: ^run_id}]} =
               Runs.list(TestRepo, flow_slug: "bounded_time", started_before: boundary)

      assert {:ok, 1} =
               Runs.count(TestRepo, flow_slug: "bounded_time", started_before: boundary)

      assert {:ok, []} =
               Runs.list(TestRepo,
                 flow_slug: "bounded_time",
                 started_before: DateTime.add(boundary, -1, :second)
               )
    end

    test "filters by run_id_prefix using exact and partial UUID prefixes" do
      create_flow("prefix_search")
      add_step("prefix_search", "work")
      first_id = start_flow_run("prefix_search", %{"n" => 1})
      second_id = start_flow_run("prefix_search", %{"n" => 2})

      prefix_8 = String.slice(first_id, 0, 8)
      prefix_hyphen = String.slice(first_id, 0, 11) |> String.upcase()

      assert {:ok, [%RunSummary{run_id: ^first_id}]} =
               Runs.list(TestRepo, flow_slug: "prefix_search", run_id_prefix: first_id)

      assert {:ok, [%RunSummary{run_id: ^first_id}]} =
               Runs.list(TestRepo, flow_slug: "prefix_search", run_id_prefix: prefix_8)

      assert {:ok, 1} =
               Runs.count(TestRepo, flow_slug: "prefix_search", run_id_prefix: prefix_hyphen)

      assert {:ok, []} =
               Runs.list(TestRepo, flow_slug: "prefix_search", run_id_prefix: "not-hex")

      assert {:ok, 0} =
               Runs.count(TestRepo, flow_slug: "prefix_search", run_id_prefix: "not-hex")

      assert {:ok, runs} =
               Runs.list(TestRepo, flow_slug: "prefix_search", run_id_prefix: "   ")

      assert runs |> Enum.map(& &1.run_id) |> Enum.sort() == Enum.sort([first_id, second_id])
    end

    test "filters by error_contains across step_states and step_tasks without duplicating runs" do
      create_flow("error_search")
      add_step("error_search", "fanout", type: "map")

      state_err_run = start_flow_run("error_search", ["a", "b"])
      task_err_run = start_flow_run("error_search", ["a", "b"])
      other_run = start_flow_run("error_search", ["a"])

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'failed', failed_at = now(),
            error_message = 'Upstream 100% quota_exceeded on node\\1'
        WHERE run_id = $1 AND step_slug = 'fanout'
        """,
        [Ecto.UUID.dump!(state_err_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_tasks
        SET error_message = 'Transient socket_timeout while dialing'
        WHERE run_id = $1 AND step_slug = 'fanout'
        """,
        [Ecto.UUID.dump!(task_err_run)]
      )

      TestRepo.update_all(from(t in StepTask, where: t.run_id == ^other_run),
        set: [error_message: "Transient socketXtimeout while dialing"]
      )

      scope = [flow_slug: "error_search"]

      assert {:ok, [%RunSummary{run_id: ^state_err_run}]} =
               Runs.list(TestRepo, scope ++ [error_contains: "100% QUOTA_EXCEEDED"])

      assert {:ok, [%RunSummary{run_id: ^state_err_run}]} =
               Runs.list(TestRepo, scope ++ [error_contains: "node\\1"])

      assert {:ok, []} =
               Runs.list(TestRepo, scope ++ [error_contains: "quotaXexceeded"])

      assert {:ok, [%RunSummary{run_id: ^task_err_run}]} =
               Runs.list(TestRepo, scope ++ [error_contains: "socket_timeout"])

      assert {:ok, 1} =
               Runs.count(TestRepo, scope ++ [error_contains: "socket_timeout"])

      assert {:ok, 3} = Runs.count(TestRepo, scope ++ [error_contains: "  "])
    end

    test "filters by flow_slug_contains, step_slug_contains, and payload_contains across run, state, and task JSON" do
      create_flow("billing_invoice_sync")
      add_step("billing_invoice_sync", "fetch_ledger")
      add_step("billing_invoice_sync", "fanout_items", deps: ["fetch_ledger"], type: "map")

      create_flow("other_pipeline")
      add_step("other_pipeline", "noop")

      input_run = start_flow_run("billing_invoice_sync", %{"customer" => "northwind_co"})
      output_run = start_flow_run("billing_invoice_sync", %{})
      state_output_run = start_flow_run("billing_invoice_sync", %{})
      task_output_run = start_flow_run("other_pipeline", %{})

      TestRepo.query!(
        """
        UPDATE pgflow.runs
        SET status = 'completed', remaining_steps = 0, completed_at = started_at,
            output = '{"receipt_code":"RCPT-9981"}'::jsonb
        WHERE run_id = $1
        """,
        [Ecto.UUID.dump!(output_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'completed', remaining_tasks = 0, started_at = created_at,
            completed_at = created_at, output = '{"ledger_ref":"LEDGER-4410"}'::jsonb
        WHERE run_id = $1 AND step_slug = 'fetch_ledger'
        """,
        [Ecto.UUID.dump!(state_output_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_tasks
        SET status = 'completed', started_at = queued_at, completed_at = queued_at,
            output = '{"task_marker":"TASK-OUT-773"}'::jsonb
        WHERE run_id = $1 AND step_slug = 'noop' AND task_index = 0
        """,
        [Ecto.UUID.dump!(task_output_run)]
      )

      for term <- ["LEDGER-4410", "TASK-OUT-773"] do
        assert {:ok, []} = Runs.list(TestRepo, search: term)
        assert {:ok, 0} = Runs.count(TestRepo, search: term)
      end

      scope = [flow_slug: ["billing_invoice_sync", "other_pipeline"], time_range: :last_hour]

      assert {:ok, 3} =
               Runs.count(TestRepo, scope ++ [flow_slug_contains: "invoice_sync"])

      assert {:ok, 0} =
               Runs.count(TestRepo, scope ++ [flow_slug_contains: "invoiceXsync"])

      assert {:ok, 3} =
               Runs.count(TestRepo, scope ++ [step_slug_contains: "fetch_ledger"])

      assert {:ok, 3} = Runs.count(TestRepo, scope ++ [step_slug_contains: "_"])
      assert {:ok, 3} = Runs.count(TestRepo, scope ++ [search: "billing_invoice_sync"])

      assert {:ok, [%RunSummary{run_id: ^input_run}]} =
               Runs.list(TestRepo, scope ++ [payload_contains: "NORTHWIND_CO"])

      assert {:ok, [%RunSummary{run_id: ^output_run}]} =
               Runs.list(TestRepo, scope ++ [payload_contains: "RCPT-9981"])

      assert {:ok, [%RunSummary{run_id: ^state_output_run}]} =
               Runs.list(TestRepo, scope ++ [payload_contains: "LEDGER-4410"])

      assert {:ok, [%RunSummary{run_id: ^task_output_run}]} =
               Runs.list(TestRepo, scope ++ [payload_contains: "TASK-OUT-773"])

      assert {:ok, 1} =
               Runs.count(TestRepo, scope ++ [payload_contains: "TASK-OUT-773"])
    end

    test "deep payload search requires an explicit lower time bound" do
      assert {:error, :missing_time_window} = Runs.list(TestRepo, payload_contains: "token")

      assert {:error, :missing_time_window} =
               Runs.count(TestRepo, payload_contains: "token", started_before: DateTime.utc_now())

      assert {:ok, 0} = Runs.count(TestRepo, payload_contains: "   ")
    end

    test "text searches default to the last day but support explicit historical windows" do
      create_flow("past_search")
      add_step("past_search", "work")
      id = start_flow_run("past_search", %{})

      TestRepo.update_all(from(r in Run, where: r.run_id == ^id),
        set: [started_at: ~U[2020-01-15 12:00:00.000000Z]]
      )

      TestRepo.update_all(from(t in StepTask, where: t.run_id == ^id),
        set: [error_message: "old issue"]
      )

      for filter <- [[search: "old issue"], [error_contains: "old issue"]] do
        assert {:ok, []} = Runs.list(TestRepo, filter)
        assert {:ok, 0} = Runs.count(TestRepo, filter)

        assert {:ok, [%{run_id: ^id}]} =
                 Runs.list(TestRepo, filter ++ [started_after: ~U[2020-01-15 00:00:00Z]])
      end

      assert {:ok, 1} = Runs.count(TestRepo, run_id_prefix: id)

      # Without a start, the window is the 24 hours before the end.
      for {ends_at, count} <- [{~U[2020-01-16 11:00:00Z], 1}, {~U[2020-01-16 13:00:00Z], 0}] do
        assert {:ok, ^count} = Runs.count(TestRepo, search: "old issue", started_before: ends_at)
      end
    end

    test "payload search matches JSON text, where quotes are escaped" do
      create_flow("json_text_search")
      add_step("json_text_search", "work")
      start_flow_run("json_text_search", %{"note" => ~s(say "hi")})

      assert {:ok, 0} = Runs.count(TestRepo, search: ~s(say "hi"))
      assert {:ok, 1} = Runs.count(TestRepo, search: ~S(say \"hi\"))
    end

    test "unified search matches run IDs, run JSON, slugs and errors" do
      create_flow("unified_alpha_flow")
      add_step("unified_alpha_flow", "charge_card")
      create_flow("unified_beta_flow")
      add_step("unified_beta_flow", "emit_webhook")

      domain_uuid = "b51f70bb-281a-48e7-b926-db44827ac264"
      uuid_run = start_flow_run("unified_alpha_flow", %{})
      input_run = start_flow_run("unified_alpha_flow", %{"account_id" => domain_uuid})
      error_run = start_flow_run("unified_alpha_flow", %{})
      task_run = start_flow_run("unified_beta_flow", %{})

      TestRepo.update_all(from(r in Run, where: r.run_id == ^uuid_run),
        set: [
          status: "completed",
          remaining_steps: 0,
          completed_at: DateTime.utc_now(),
          output: %{"code" => "RCPT-9981"}
        ]
      )

      TestRepo.update_all(from(s in StepState, where: s.run_id == ^error_run),
        set: [error_message: "deadbeef detected on 50% shard"]
      )

      TestRepo.update_all(from(t in StepTask, where: t.run_id == ^task_run),
        set: [error_message: "task-only 503"]
      )

      for {term, id} <- [
            {uuid_run, uuid_run},
            {String.slice(uuid_run, 0, 8), uuid_run},
            {domain_uuid, input_run},
            {"RCPT-9981", uuid_run},
            {"deadbeef", error_run},
            {"50% shard", error_run},
            {"emit_webhook", task_run},
            {"beta_flow", task_run},
            {"task-only 503", task_run}
          ] do
        assert {:ok, [%RunSummary{run_id: ^id}]} = Runs.list(TestRepo, search: term)
        assert {:ok, 1} = Runs.count(TestRepo, search: term)
      end

      assert {:ok, 1} = Runs.count(TestRepo, search: "webhook", flow_slug: "unified_beta_flow")
      assert {:ok, 0} = Runs.count(TestRepo, search: "webhook", flow_slug: "unified_alpha_flow")
      assert {:ok, 4} = Runs.count(TestRepo, search: "   ")
    end

    test "primary errors prefer states, then failed tasks over retries, with newest non-null times first" do
      for {id, message} <- PgFlow.RunErrorFixtures.runs_with_errors() do
        assert {:ok, [%RunSummary{error_message: ^message}]} =
                 Runs.list(TestRepo, run_id_prefix: id)
      end
    end

    test "projects primary error_message on RunSummary without leaking condition skips or succeeded retries" do
      create_flow("summary_errors")
      add_step("summary_errors", "first")
      add_step("summary_errors", "second")

      failed_run = start_flow_run("summary_errors", %{})
      retrying_run = start_flow_run("summary_errors", %{})
      retried_ok_run = start_flow_run("summary_errors", %{})
      skipped_cond_run = start_flow_run("summary_errors", %{})
      skipped_handler_run = start_flow_run("summary_errors", %{})

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'skipped', skip_reason = 'handler_failed', skipped_at = now(),
            remaining_tasks = NULL, error_message = 'earlier skipped error'
        WHERE run_id = $1 AND step_slug = 'first'
        """,
        [Ecto.UUID.dump!(failed_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'failed', failed_at = now(), error_message = 'fatal step failure'
        WHERE run_id = $1 AND step_slug = 'second'
        """,
        [Ecto.UUID.dump!(failed_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_tasks
        SET status = 'queued', error_message = 'retry attempt 1 timed out'
        WHERE run_id = $1 AND step_slug = 'first' AND task_index = 0
        """,
        [Ecto.UUID.dump!(retrying_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_tasks
        SET status = 'completed', completed_at = queued_at,
            error_message = 'stale retry error'
        WHERE run_id = $1 AND step_slug = 'first' AND task_index = 0
        """,
        [Ecto.UUID.dump!(retried_ok_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'skipped', skip_reason = 'condition_unmet', skipped_at = now(),
            remaining_tasks = NULL, error_message = 'Condition not met'
        WHERE run_id = $1 AND step_slug = 'first'
        """,
        [Ecto.UUID.dump!(skipped_cond_run)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_states
        SET status = 'skipped', skip_reason = 'handler_failed', skipped_at = now(),
            remaining_tasks = NULL, error_message = 'optional step crashed'
        WHERE run_id = $1 AND step_slug = 'first'
        """,
        [Ecto.UUID.dump!(skipped_handler_run)]
      )

      {:ok, summaries} = Runs.list(TestRepo, flow_slug: "summary_errors")
      by_id = Map.new(summaries, &{&1.run_id, &1.error_message})

      assert by_id[failed_run] == "fatal step failure"
      assert by_id[retrying_run] == "retry attempt 1 timed out"
      assert Map.fetch!(by_id, retried_ok_run) == nil

      assert {:ok, [%RunSummary{run_id: ^retried_ok_run, error_message: nil}]} =
               Runs.list(TestRepo, error_contains: "stale retry error")

      assert Map.fetch!(by_id, skipped_cond_run) == nil
      assert by_id[skipped_handler_run] == "optional step crashed"
    end
  end

  describe "step state and task reads" do
    test "return ordered schema structs with every persisted task field" do
      create_flow("task_reads")
      add_step("task_reads", "fanout", type: "map")
      run_id = start_flow_run("task_reads", ["a", "b"])

      worker_id = Ecto.UUID.generate()
      queued_at = ~U[2026-08-28 12:00:00.000000Z]
      started_at = ~U[2026-08-28 12:01:00.000000Z]
      failed_at = ~U[2026-08-28 12:02:00.000000Z]
      last_requeued_at = ~U[2026-08-28 12:00:30.000000Z]
      permanently_stalled_at = ~U[2026-08-28 12:03:00.000000Z]

      TestRepo.query!(
        """
        INSERT INTO pgflow.workers (worker_id, queue_name, function_name)
        VALUES ($1, 'task_reads', 'Elixir.TaskReads.perform/2')
        """,
        [Ecto.UUID.dump!(worker_id)]
      )

      TestRepo.query!(
        """
        UPDATE pgflow.step_tasks
        SET message_id = 999, status = 'failed', attempts_count = 3,
            error_message = 'provider unavailable', output = '{"partial":[1,2]}'::jsonb,
            queued_at = $2, started_at = $3, completed_at = NULL, failed_at = $4,
            last_worker_id = $5, requeued_count = 2, last_requeued_at = $6,
            permanently_stalled_at = $7
        WHERE run_id = $1 AND step_slug = 'fanout' AND task_index = 1
        """,
        [
          Ecto.UUID.dump!(run_id),
          queued_at,
          started_at,
          failed_at,
          Ecto.UUID.dump!(worker_id),
          last_requeued_at,
          permanently_stalled_at
        ]
      )

      assert {:ok, [%StepState{step_slug: "fanout"}]} = Runs.list_step_states(TestRepo, run_id)
      assert {:ok, tasks} = Runs.list_step_tasks(TestRepo, run_id, "fanout")
      assert Enum.map(tasks, & &1.task_index) == [0, 1]

      assert {:ok, run_tasks} = Runs.list_run_tasks(TestRepo, run_id)
      assert Enum.map(run_tasks, &{&1.step_slug, &1.task_index}) == [{"fanout", 0}, {"fanout", 1}]
      assert Enum.all?(run_tasks, &match?(%StepTask{}, &1))

      assert {:ok, task} = Runs.get_step_task(TestRepo, run_id, "fanout", 1)

      assert %StepTask{
               flow_slug: "task_reads",
               run_id: ^run_id,
               step_slug: "fanout",
               message_id: 999,
               task_index: 1,
               status: "failed",
               attempts_count: 3,
               error_message: "provider unavailable",
               output: %{"partial" => [1, 2]},
               queued_at: ^queued_at,
               completed_at: nil,
               failed_at: ^failed_at,
               started_at: ^started_at,
               last_worker_id: ^worker_id,
               requeued_count: 2,
               last_requeued_at: ^last_requeued_at,
               permanently_stalled_at: ^permanently_stalled_at
             } = task

      assert {:error, :not_found} = Runs.get_step_task(TestRepo, run_id, "fanout", 8)
      assert {:error, :invalid_id} = Runs.list_step_states(TestRepo, "bad-id")
      assert {:error, :invalid_id} = Runs.list_run_tasks(TestRepo, "bad-id")
      assert {:error, :invalid_id} = Runs.list_step_tasks(TestRepo, "bad-id", "fanout")
      assert {:error, :invalid_id} = Runs.get_step_task(TestRepo, "bad-id", "fanout", 0)
    end
  end

  describe "adjacent/3" do
    test "navigates deterministically across runs with identical timestamps" do
      create_flow("adjacent_runs")
      add_step("adjacent_runs", "work")

      run_ids =
        Enum.map(1..3, fn index -> start_flow_run("adjacent_runs", %{"index" => index}) end)

      timestamp = ~U[2026-08-28 12:00:00.000000Z]

      TestRepo.query!(
        "UPDATE pgflow.runs SET started_at = $1 WHERE flow_slug = 'adjacent_runs'",
        [timestamp]
      )

      [newest, middle, oldest] = Enum.sort(run_ids, :desc)
      assert {:ok, ^oldest} = Runs.adjacent(TestRepo, middle, :next)
      assert {:ok, ^newest} = Runs.adjacent(TestRepo, middle, :prev)
      assert {:error, :not_found} = Runs.adjacent(TestRepo, oldest, :next)
      assert {:error, :not_found} = Runs.adjacent(TestRepo, newest, :prev)
      assert {:error, :invalid_id} = Runs.adjacent(TestRepo, "bad-id", :next)
      assert {:error, :invalid_direction} = Runs.adjacent(TestRepo, middle, :sideways)
    end
  end

  describe "history/3" do
    test "returns typed history cells in deterministic run and step order" do
      create_flow("history_runs")
      add_step("history_runs", "zeta")
      add_step("history_runs", "alpha")
      older_id = start_flow_run("history_runs", %{"position" => "older"})
      newer_id = start_flow_run("history_runs", %{"position" => "newer"})

      TestRepo.query!(
        "UPDATE pgflow.runs SET started_at = now() - interval '1 minute' WHERE run_id = $1",
        [
          Ecto.UUID.dump!(older_id)
        ]
      )

      assert {:ok, cells} = Runs.history(TestRepo, "history_runs", limit: 2)
      assert Enum.all?(cells, &match?(%RunHistoryCell{}, &1))

      assert Enum.map(cells, &{&1.run_id, &1.step_slug}) == [
               {newer_id, "alpha"},
               {newer_id, "zeta"},
               {older_id, "alpha"},
               {older_id, "zeta"}
             ]
    end
  end
end
