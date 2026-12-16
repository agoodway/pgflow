defmodule PgFlow.FlowCompilerTest do
  use ExUnit.Case, async: true

  alias PgFlow.Flow.{Definition, Step}
  alias PgFlow.FlowCompiler
  alias PgFlow.TestFlows.{LinearFlow, MapFlow, ParallelFlow, SimpleFlow}

  describe "compile/1" do
    test "compiles a simple flow with one step" do
      definition = %Definition{
        slug: :simple_flow,
        module: TestFlow,
        opts: [max_attempts: 3, base_delay: 5, timeout: 60],
        steps: [
          %Step{slug: :step_a, step_type: :single, depends_on: []}
        ]
      }

      sql_statements = FlowCompiler.compile(definition)

      assert length(sql_statements) == 2

      [flow_sql, step_sql] = sql_statements

      assert flow_sql == "SELECT pgflow.create_flow('simple_flow', 3, 5, 60)"

      assert step_sql ==
               "SELECT pgflow.add_step('simple_flow', 'step_a', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')"
    end

    test "compiles a flow with multiple steps and dependencies" do
      definition = %Definition{
        slug: :multi_step_flow,
        module: TestFlow,
        opts: [max_attempts: 3, base_delay: 1, timeout: 30],
        steps: [
          %Step{slug: :step_a, step_type: :single, depends_on: []},
          %Step{slug: :step_b, step_type: :single, depends_on: [:step_a]},
          %Step{slug: :step_c, step_type: :single, depends_on: [:step_a]},
          %Step{slug: :step_d, step_type: :single, depends_on: [:step_b, :step_c]}
        ]
      }

      sql_statements = FlowCompiler.compile(definition)

      assert length(sql_statements) == 5

      [flow_sql, step_a_sql, step_b_sql, step_c_sql, step_d_sql] = sql_statements

      assert flow_sql == "SELECT pgflow.create_flow('multi_step_flow', 3, 1, 30)"

      assert step_a_sql ==
               "SELECT pgflow.add_step('multi_step_flow', 'step_a', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')"

      assert step_b_sql ==
               "SELECT pgflow.add_step('multi_step_flow', 'step_b', ARRAY['step_a']::text[], NULL, NULL, NULL, NULL, 'single')"

      assert step_c_sql ==
               "SELECT pgflow.add_step('multi_step_flow', 'step_c', ARRAY['step_a']::text[], NULL, NULL, NULL, NULL, 'single')"

      assert step_d_sql ==
               "SELECT pgflow.add_step('multi_step_flow', 'step_d', ARRAY['step_b', 'step_c']::text[], NULL, NULL, NULL, NULL, 'single')"
    end

    test "compiles a flow with map steps" do
      definition = %Definition{
        slug: :map_flow,
        module: TestFlow,
        opts: [max_attempts: 2, base_delay: 5, timeout: 120],
        steps: [
          %Step{slug: :generate_items, step_type: :single, depends_on: []},
          %Step{slug: :process_items, step_type: :map, depends_on: [:generate_items]},
          %Step{slug: :aggregate, step_type: :single, depends_on: [:process_items]}
        ]
      }

      sql_statements = FlowCompiler.compile(definition)

      assert length(sql_statements) == 4

      [_flow_sql, _gen_sql, map_sql, _agg_sql] = sql_statements

      assert map_sql ==
               "SELECT pgflow.add_step('map_flow', 'process_items', ARRAY['generate_items']::text[], NULL, NULL, NULL, NULL, 'map')"
    end

    test "compiles a flow with step-level overrides" do
      definition = %Definition{
        slug: :custom_flow,
        module: TestFlow,
        opts: [max_attempts: 3, base_delay: 1, timeout: 60],
        steps: [
          %Step{
            slug: :custom_step,
            step_type: :single,
            depends_on: [],
            max_attempts: 5,
            base_delay: 10,
            timeout: 300,
            start_delay: 60
          }
        ]
      }

      sql_statements = FlowCompiler.compile(definition)

      [_flow_sql, step_sql] = sql_statements

      assert step_sql ==
               "SELECT pgflow.add_step('custom_flow', 'custom_step', ARRAY[]::text[], 5, 10, 300, 60, 'single')"
    end

    test "handles default options when not provided" do
      definition = %Definition{
        slug: :default_flow,
        module: TestFlow,
        opts: [],
        steps: [
          %Step{slug: :step, step_type: :single, depends_on: []}
        ]
      }

      sql_statements = FlowCompiler.compile(definition)

      [flow_sql, _step_sql] = sql_statements

      # Default values: max_attempts: 3, base_delay: 1, timeout: 60
      assert flow_sql == "SELECT pgflow.create_flow('default_flow', 3, 1, 60)"
    end
  end

  describe "create_flow_sql/1" do
    test "generates correct SQL for flow creation" do
      definition = %Definition{
        slug: :test_flow,
        module: TestFlow,
        opts: [max_attempts: 5, base_delay: 10, timeout: 120],
        steps: []
      }

      sql = FlowCompiler.create_flow_sql(definition)

      assert sql == "SELECT pgflow.create_flow('test_flow', 5, 10, 120)"
    end

    test "escapes single quotes in flow slug" do
      definition = %Definition{
        slug: :"test'flow",
        module: TestFlow,
        opts: [max_attempts: 3, base_delay: 1, timeout: 60],
        steps: []
      }

      sql = FlowCompiler.create_flow_sql(definition)

      assert sql == "SELECT pgflow.create_flow('test''flow', 3, 1, 60)"
    end
  end

  describe "add_step_sql/2" do
    test "generates correct SQL for a step without dependencies" do
      step = %Step{slug: :my_step, step_type: :single, depends_on: []}

      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'my_step', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')"
    end

    test "generates correct SQL for a step with dependencies" do
      step = %Step{slug: :my_step, step_type: :single, depends_on: [:dep_a, :dep_b]}

      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'my_step', ARRAY['dep_a', 'dep_b']::text[], NULL, NULL, NULL, NULL, 'single')"
    end

    test "generates correct SQL for a map step" do
      step = %Step{slug: :map_step, step_type: :map, depends_on: [:source_step]}

      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'map_step', ARRAY['source_step']::text[], NULL, NULL, NULL, NULL, 'map')"
    end

    test "generates correct SQL with all optional parameters" do
      step = %Step{
        slug: :custom_step,
        step_type: :single,
        depends_on: [:prev_step],
        max_attempts: 5,
        base_delay: 10,
        timeout: 300,
        start_delay: 60
      }

      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'custom_step', ARRAY['prev_step']::text[], 5, 10, 300, 60, 'single')"
    end

    test "treats zero values as NULL (use flow defaults)" do
      step = %Step{
        slug: :step,
        step_type: :single,
        depends_on: [],
        max_attempts: 0,
        base_delay: 0,
        timeout: 0,
        start_delay: 0
      }

      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'step', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')"
    end

    test "omits condition args when none are set" do
      step = %Step{slug: :plain}
      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'plain', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')"
    end

    test "emits required_input_pattern as a named arg and omits when_unmet when unset" do
      step = %Step{slug: :premium, if: %{plan: "premium"}}
      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'premium', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single', required_input_pattern => '{\"plan\":\"premium\"}'::jsonb)"

      refute sql =~ "when_unmet"
    end

    test "encodes skip_cascade as skip-cascade" do
      step = %Step{slug: :branch, if: %{on: true}, when_unmet: :skip_cascade}
      sql = FlowCompiler.add_step_sql(:my_flow, step)
      assert sql =~ "when_unmet => 'skip-cascade'"
      refute sql =~ "skip_cascade"
    end

    test "emits if_not and when_exhausted as named args" do
      step = %Step{
        slug: :email,
        if_not: %{plan: "premium"},
        when_unmet: :skip,
        when_exhausted: :skip
      }

      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'email', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single', forbidden_input_pattern => '{\"plan\":\"premium\"}'::jsonb, when_unmet => 'skip', when_exhausted => 'skip')"
    end

    test "omits when_unmet and when_exhausted entirely when the step doesn't set them" do
      step = %Step{slug: :branch, if: %{on: true}}
      sql = FlowCompiler.add_step_sql(:my_flow, step)

      refute sql =~ "when_unmet"
      refute sql =~ "when_exhausted"
    end

    test "emits when_exhausted alone (no if/if_not/when_unmet) as a named arg" do
      step = %Step{slug: :email, when_exhausted: :skip}
      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'email', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single', when_exhausted => 'skip')"
    end

    test "unconditional 8-arg positional form is unaffected by named-arg support" do
      step = %Step{slug: :plain, step_type: :single, depends_on: [:dep_a]}
      sql = FlowCompiler.add_step_sql(:my_flow, step)

      assert sql ==
               "SELECT pgflow.add_step('my_flow', 'plain', ARRAY['dep_a']::text[], NULL, NULL, NULL, NULL, 'single')"

      refute sql =~ "=>"
    end
  end

  describe "integration with real flow definitions" do
    test "compiles SimpleFlow definition" do
      definition = SimpleFlow.__pgflow_definition__()
      sql_statements = FlowCompiler.compile(definition)

      assert length(sql_statements) == 2

      [flow_sql, step_sql] = sql_statements

      assert flow_sql =~ "SELECT pgflow.create_flow('simple_flow'"
      assert step_sql =~ "SELECT pgflow.add_step('simple_flow', 'process'"
    end

    test "compiles LinearFlow definition" do
      definition = LinearFlow.__pgflow_definition__()
      sql_statements = FlowCompiler.compile(definition)

      # 1 flow + 3 steps
      assert length(sql_statements) == 4

      [flow_sql | step_sqls] = sql_statements

      assert flow_sql =~ "SELECT pgflow.create_flow('linear_flow'"

      # Check step order and dependencies
      [step_a, step_b, step_c] = step_sqls
      assert step_a =~ "'step_a', ARRAY[]::text[]"
      assert step_b =~ "'step_b', ARRAY['step_a']::text[]"
      assert step_c =~ "'step_c', ARRAY['step_b']::text[]"
    end

    test "compiles ParallelFlow definition" do
      definition = ParallelFlow.__pgflow_definition__()
      sql_statements = FlowCompiler.compile(definition)

      # 1 flow + 4 steps
      assert length(sql_statements) == 5

      [_flow_sql | step_sqls] = sql_statements

      # step_d depends on both step_b and step_c
      step_d_sql = List.last(step_sqls)
      assert step_d_sql =~ "'step_d'"
      assert step_d_sql =~ "ARRAY['step_b', 'step_c']::text[]"
    end

    test "compiles MapFlow definition" do
      definition = MapFlow.__pgflow_definition__()
      sql_statements = FlowCompiler.compile(definition)

      # 1 flow + 2 steps
      assert length(sql_statements) == 3

      [_flow_sql | step_sqls] = sql_statements

      # First step is a map step
      [map_step_sql, _aggregate_sql] = step_sqls
      assert map_step_sql =~ "'process_items'"
      assert map_step_sql =~ "'map'"
    end
  end

  describe "cron SQL generation" do
    test "cron_schedule_sql/3 generates portable pgflow.schedule_cron SQL by default" do
      sql = FlowCompiler.cron_schedule_sql(:test_flow, "0 * * * *", %{})

      assert sql ==
               "SELECT pgflow.schedule_cron('test_flow', '0 * * * *', '{}'::jsonb, 'Etc/UTC', 'auto')"
    end

    test "cron_schedule_sql/3 includes input JSON" do
      sql = FlowCompiler.cron_schedule_sql(:test_flow, "*/5 * * * *", %{key: "value"})

      assert sql ==
               "SELECT pgflow.schedule_cron('test_flow', '*/5 * * * *', '{\"key\":\"value\"}'::jsonb, 'Etc/UTC', 'auto')"
    end

    test "cron_schedule_sql/4 supports cron_backend: :elixir and custom cron_timezone" do
      sql =
        FlowCompiler.cron_schedule_sql(
          :test_flow,
          "0 9 * * *",
          %{env: "prod"},
          cron_backend: :elixir,
          cron_timezone: "America/New_York"
        )

      assert sql ==
               "SELECT pgflow.schedule_cron('test_flow', '0 9 * * *', '{\"env\":\"prod\"}'::jsonb, 'America/New_York', 'elixir')"
    end

    test "cron_schedule_sql/4 supports explicit cron_backend: :pg_cron legacy SQL" do
      sql =
        FlowCompiler.cron_schedule_sql(
          :test_flow,
          "0 * * * *",
          %{key: "value"},
          cron_backend: :pg_cron
        )

      assert sql ==
               "SELECT cron.schedule('pgflow:test_flow', '0 * * * *', $$SELECT pgflow.start_flow('test_flow', '{\"key\":\"value\"}'::jsonb)$$)"
    end

    test "literal dollar delimiters in input cannot end the pg_cron command" do
      sql =
        FlowCompiler.cron_schedule_sql(:test_flow, "@hourly", %{note: "it's $$"},
          cron_backend: :pg_cron
        )

      assert sql =~ "'SELECT pgflow.start_flow(''test_flow'',"
      assert sql =~ "it''''s $$"
    end

    test "cron_schedule_sql/4 escapes single quotes across slug, expression, input, and timezone" do
      portable_sql =
        FlowCompiler.cron_schedule_sql(
          :"owner's_flow",
          "0 * * * *",
          %{note: "it's"},
          cron_backend: :auto,
          cron_timezone: "Etc/O'UTC"
        )

      assert portable_sql ==
               "SELECT pgflow.schedule_cron('owner''s_flow', '0 * * * *', '{\"note\":\"it''s\"}'::jsonb, 'Etc/O''UTC', 'auto')"

      pg_cron_sql =
        FlowCompiler.cron_schedule_sql(
          :"owner's_flow",
          "0 * * * *",
          %{note: "it's"},
          cron_backend: :pg_cron
        )

      assert pg_cron_sql ==
               "SELECT cron.schedule('pgflow:owner''s_flow', '0 * * * *', $$SELECT pgflow.start_flow('owner''s_flow', '{\"note\":\"it''s\"}'::jsonb)$$)"
    end

    test "cron_schedule_sql/4 validates cron_backend, cron_timezone, and unknown options" do
      assert_raise ArgumentError, ~r/cron_backend must be one of/, fn ->
        FlowCompiler.cron_schedule_sql(:test_flow, "0 * * * *", %{}, cron_backend: :invalid)
      end

      assert_raise ArgumentError, ~r/cron_timezone must be a non-empty string/, fn ->
        FlowCompiler.cron_schedule_sql(:test_flow, "0 * * * *", %{}, cron_timezone: "")
      end

      assert_raise ArgumentError, ~r/cron_timezone must be a non-empty string/, fn ->
        FlowCompiler.cron_schedule_sql(:test_flow, "0 * * * *", %{}, cron_timezone: "   ")
      end

      assert_raise ArgumentError, ~r/cron_timezone must be a non-empty string/, fn ->
        FlowCompiler.cron_schedule_sql(:test_flow, "0 * * * *", %{}, cron_timezone: :utc)
      end

      assert_raise ArgumentError, ~r/unknown keys/, fn ->
        FlowCompiler.cron_schedule_sql(:test_flow, "0 * * * *", %{}, backend: :elixir)
      end
    end

    test "cron_unschedule_sql/1 generates portable pgflow.unschedule_cron SQL by default" do
      sql = FlowCompiler.cron_unschedule_sql(:test_flow)

      assert sql == "SELECT pgflow.unschedule_cron('test_flow', 'auto')"
    end

    test "cron_unschedule_sql/2 supports cron_backend: :elixir" do
      sql = FlowCompiler.cron_unschedule_sql(:test_flow, cron_backend: :elixir)

      assert sql == "SELECT pgflow.unschedule_cron('test_flow', 'elixir')"
    end

    test "cron_unschedule_sql/2 supports explicit cron_backend: :pg_cron owner-scoped SQL" do
      sql = FlowCompiler.cron_unschedule_sql(:test_flow, cron_backend: :pg_cron)

      assert sql ==
               "SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname = 'pgflow:test_flow' AND username = CURRENT_USER"
    end

    test "cron_unschedule_sql/2 escapes single quotes in the flow slug for all backends" do
      assert FlowCompiler.cron_unschedule_sql(:"owner's_flow") ==
               "SELECT pgflow.unschedule_cron('owner''s_flow', 'auto')"

      assert FlowCompiler.cron_unschedule_sql(:"owner's_flow", cron_backend: :elixir) ==
               "SELECT pgflow.unschedule_cron('owner''s_flow', 'elixir')"

      assert FlowCompiler.cron_unschedule_sql(:"owner's_flow", cron_backend: :pg_cron) ==
               "SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname = 'pgflow:owner''s_flow' AND username = CURRENT_USER"
    end

    test "cron_unschedule_sql/2 validates cron_backend and unknown options" do
      assert_raise ArgumentError, ~r/cron_backend must be one of/, fn ->
        FlowCompiler.cron_unschedule_sql(:test_flow, cron_backend: :bogus)
      end

      assert_raise ArgumentError, ~r/unknown keys/, fn ->
        FlowCompiler.cron_unschedule_sql(:test_flow, cron_timezone: "Etc/UTC")
      end
    end

    test "has_cron?/1 returns false for module without cron" do
      refute FlowCompiler.has_cron?(SimpleFlow)
    end

    test "compile/1 includes portable cron SQL for flow with cron option" do
      defmodule CronTestFlow do
        use PgFlow.Flow

        @flow slug: :cron_test_flow, cron: [schedule: "0 * * * *", input: %{test: true}]

        step :process do
          fn input, _ctx -> input end
        end
      end

      definition = CronTestFlow.__pgflow_definition__()
      sql_statements = FlowCompiler.compile(definition)

      # 1 flow + 1 step + 1 cron schedule
      assert length(sql_statements) == 3

      cron_sql = List.last(sql_statements)

      assert cron_sql ==
               "SELECT pgflow.schedule_cron('cron_test_flow', '0 * * * *', '{\"test\":true}'::jsonb, 'Etc/UTC', 'auto')"
    end

    test "compile/2 forwards cron_backend and cron_timezone options" do
      defmodule CronBackendTestFlow do
        use PgFlow.Flow

        @flow slug: :cron_backend_test_flow, cron: [schedule: "0 9 * * *", input: %{mode: "full"}]

        step :process do
          fn input, _ctx -> input end
        end
      end

      definition = CronBackendTestFlow.__pgflow_definition__()

      elixir_sql =
        definition
        |> FlowCompiler.compile(cron_backend: :elixir, cron_timezone: "America/New_York")
        |> List.last()

      assert elixir_sql ==
               "SELECT pgflow.schedule_cron('cron_backend_test_flow', '0 9 * * *', '{\"mode\":\"full\"}'::jsonb, 'America/New_York', 'elixir')"

      pg_cron_sql =
        definition
        |> FlowCompiler.compile(cron_backend: :pg_cron)
        |> List.last()

      assert pg_cron_sql ==
               "SELECT cron.schedule('pgflow:cron_backend_test_flow', '0 9 * * *', $$SELECT pgflow.start_flow('cron_backend_test_flow', '{\"mode\":\"full\"}'::jsonb)$$)"
    end

    test "compile/2 can omit cron SQL without changing definition SQL" do
      defmodule CronOmittedFlow do
        use PgFlow.Flow

        @flow slug: :cron_omitted_flow, cron: [schedule: "0 * * * *"]

        step :process do
          fn input, _ctx -> input end
        end
      end

      definition = CronOmittedFlow.__pgflow_definition__()

      assert [flow_sql, step_sql] = FlowCompiler.compile(definition, include_cron?: false)
      assert flow_sql =~ "pgflow.create_flow('cron_omitted_flow'"
      assert step_sql =~ "pgflow.add_step('cron_omitted_flow'"
      refute Enum.any?([flow_sql, step_sql], &(&1 =~ "pgflow.schedule_cron"))
      refute Enum.any?([flow_sql, step_sql], &(&1 =~ "cron.schedule"))
    end

    test "compile/2 rejects a non-boolean include_cron? option" do
      definition = SimpleFlow.__pgflow_definition__()

      assert_raise ArgumentError, ~r/include_cron\? must be a boolean/, fn ->
        FlowCompiler.compile(definition, include_cron?: :sometimes)
      end
    end

    test "compile/2 rejects invalid cron_backend and cron_timezone options" do
      definition = SimpleFlow.__pgflow_definition__()

      assert_raise ArgumentError, ~r/cron_backend must be one of/, fn ->
        FlowCompiler.compile(definition, cron_backend: :bogus)
      end

      assert_raise ArgumentError, ~r/cron_timezone must be a non-empty string/, fn ->
        FlowCompiler.compile(definition, cron_timezone: "")
      end

      assert_raise ArgumentError, ~r/cron_timezone must be a non-empty string/, fn ->
        FlowCompiler.compile(definition, cron_timezone: "   ")
      end
    end

    test "compile/2 rejects unknown options such as a misspelled include_cron" do
      definition = SimpleFlow.__pgflow_definition__()

      assert_raise ArgumentError, ~r/unknown keys/, fn ->
        FlowCompiler.compile(definition, include_cron: false)
      end
    end

    test "compile/1 does not include cron SQL for flow without cron option" do
      definition = SimpleFlow.__pgflow_definition__()
      sql_statements = FlowCompiler.compile(definition)

      # No cron SQL should be present
      refute Enum.any?(sql_statements, &(&1 =~ "pgflow.schedule_cron"))
      refute Enum.any?(sql_statements, &(&1 =~ "cron.schedule"))
    end
  end
end
