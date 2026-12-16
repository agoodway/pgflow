defmodule PgFlow.JobCompilerTest do
  use ExUnit.Case, async: true

  alias PgFlow.Flow.{Definition, Step}
  alias PgFlow.{FlowCompiler, JobCompiler}

  describe "compile/1" do
    test "compiles a job definition with create_flow, add_step, and flow_type UPDATE" do
      definition = %Definition{
        slug: :send_email,
        module: TestJob,
        opts: [max_attempts: 3, base_delay: 5, timeout: 60],
        steps: [
          %Step{slug: :perform, step_type: :single, depends_on: []}
        ],
        flow_type: :job
      }

      sql_statements = JobCompiler.compile(definition)

      assert length(sql_statements) == 3

      [flow_sql, step_sql, update_sql] = sql_statements

      assert flow_sql == "SELECT pgflow.create_flow('send_email', 3, 5, 60)"

      assert step_sql ==
               "SELECT pgflow.add_step('send_email', 'perform', ARRAY[]::text[], NULL, NULL, NULL, NULL, 'single')"

      assert update_sql ==
               "UPDATE pgflow.flows SET flow_type = 'job' WHERE flow_slug = 'send_email'"
    end

    test "uses default options" do
      definition = %Definition{
        slug: :basic_job,
        module: TestJob,
        opts: [],
        steps: [
          %Step{slug: :perform, step_type: :single, depends_on: []}
        ],
        flow_type: :job
      }

      sql_statements = JobCompiler.compile(definition)

      [flow_sql, _step_sql, update_sql] = sql_statements

      assert flow_sql == "SELECT pgflow.create_flow('basic_job', 3, 1, 60)"

      assert update_sql ==
               "UPDATE pgflow.flows SET flow_type = 'job' WHERE flow_slug = 'basic_job'"
    end

    test "integrates with a real job module definition" do
      defmodule CompilerTestJob do
        use PgFlow.Job

        @job slug: :compiler_test_job, max_attempts: 2, base_delay: 3, timeout: 45

        perform do
          fn input, _ctx -> %{done: true, input: input} end
        end
      end

      definition = CompilerTestJob.__pgflow_definition__()
      sql_statements = JobCompiler.compile(definition)

      assert length(sql_statements) == 3

      [flow_sql, step_sql, update_sql] = sql_statements

      assert flow_sql =~ "create_flow('compiler_test_job'"
      assert step_sql =~ "add_step('compiler_test_job', 'compiler_test_job'"
      assert update_sql =~ "flow_type = 'job'"
      assert update_sql =~ "flow_slug = 'compiler_test_job'"
    end

    test "includes portable cron SQL for job with cron option" do
      defmodule CronTestJob do
        use PgFlow.Job

        @job slug: :cron_test_job, cron: [schedule: "*/10 * * * *", input: %{scheduled: true}]

        perform do
          fn _input, _ctx -> :ok end
        end
      end

      definition = CronTestJob.__pgflow_definition__()
      sql_statements = JobCompiler.compile(definition)

      # 1 flow + 1 step + 1 cron schedule + 1 update flow_type
      assert length(sql_statements) == 4

      cron_sql = Enum.at(sql_statements, 2)

      assert cron_sql ==
               "SELECT pgflow.schedule_cron('cron_test_job', '*/10 * * * *', '{\"scheduled\":true}'::jsonb, 'Etc/UTC', 'auto')"

      update_sql = List.last(sql_statements)
      assert update_sql =~ "flow_type = 'job'"
    end

    test "compile/2 forwards cron_backend and cron_timezone to FlowCompiler" do
      defmodule CronBackendTestJob do
        use PgFlow.Job

        @job slug: :cron_backend_test_job, cron: [schedule: "*/10 * * * *"]

        perform do
          fn _input, _ctx -> :ok end
        end
      end

      definition = CronBackendTestJob.__pgflow_definition__()

      elixir_statements =
        JobCompiler.compile(definition,
          cron_backend: :elixir,
          cron_timezone: "America/New_York"
        )

      assert Enum.at(elixir_statements, 2) ==
               "SELECT pgflow.schedule_cron('cron_backend_test_job', '*/10 * * * *', '{}'::jsonb, 'America/New_York', 'elixir')"

      assert List.last(elixir_statements) =~ "flow_type = 'job'"

      pg_cron_statements = JobCompiler.compile(definition, cron_backend: :pg_cron)

      assert Enum.at(pg_cron_statements, 2) ==
               "SELECT cron.schedule('pgflow:cron_backend_test_job', '*/10 * * * *', $$SELECT pgflow.start_flow('cron_backend_test_job', '{}'::jsonb)$$)"

      assert List.last(pg_cron_statements) =~ "flow_type = 'job'"
    end

    test "compile/2 omits cron SQL while retaining the job type update" do
      defmodule CronOmittedJob do
        use PgFlow.Job

        @job slug: :cron_omitted_job, cron: [schedule: "*/10 * * * *"]

        perform do
          fn _input, _ctx -> :ok end
        end
      end

      definition = CronOmittedJob.__pgflow_definition__()
      sql_statements = JobCompiler.compile(definition, include_cron?: false)

      assert length(sql_statements) == 3
      refute Enum.any?(sql_statements, &(&1 =~ "pgflow.schedule_cron"))
      refute Enum.any?(sql_statements, &(&1 =~ "cron.schedule"))
      assert List.last(sql_statements) =~ "flow_type = 'job'"
    end

    test "compile/2 propagates cron option validation" do
      definition = %Definition{
        slug: :invalid_cron_option_job,
        module: TestJob,
        opts: [],
        steps: [%Step{slug: :perform, step_type: :single, depends_on: []}],
        flow_type: :job
      }

      assert_raise ArgumentError, ~r/include_cron\? must be a boolean/, fn ->
        JobCompiler.compile(definition, include_cron?: "false")
      end

      assert_raise ArgumentError, ~r/cron_backend must be one of/, fn ->
        JobCompiler.compile(definition, cron_backend: :bogus)
      end

      assert_raise ArgumentError, ~r/cron_timezone must be a non-empty string/, fn ->
        JobCompiler.compile(definition, cron_timezone: "")
      end
    end

    test "has_cron?/1 delegates to FlowCompiler" do
      defmodule HasCronTestJob do
        use PgFlow.Job

        @job slug: :has_cron_test_job, cron: [schedule: "0 0 * * *"]

        perform do
          fn _input, _ctx -> :ok end
        end
      end

      assert JobCompiler.has_cron?(HasCronTestJob)
    end

    test "cron_unschedule_sql/1 and /2 delegate to FlowCompiler" do
      slug = :"owner's_job"

      assert JobCompiler.cron_unschedule_sql(slug) == FlowCompiler.cron_unschedule_sql(slug)

      assert JobCompiler.cron_unschedule_sql(slug) ==
               "SELECT pgflow.unschedule_cron('owner''s_job', 'auto')"

      assert JobCompiler.cron_unschedule_sql(slug, cron_backend: :elixir) ==
               "SELECT pgflow.unschedule_cron('owner''s_job', 'elixir')"

      assert JobCompiler.cron_unschedule_sql(slug, cron_backend: :pg_cron) ==
               "SELECT cron.unschedule(jobid) FROM cron.job WHERE jobname = 'pgflow:owner''s_job' AND username = CURRENT_USER"
    end
  end
end
