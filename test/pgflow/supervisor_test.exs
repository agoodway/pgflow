defmodule PgFlow.SupervisorTest do
  use ExUnit.Case, async: true

  alias PgFlow.Signal.Notify

  defmodule SupervisorTestRepo do
    @moduledoc false

    def __adapter__, do: Ecto.Adapters.Postgres
  end

  defp find_notify_child(children) do
    Enum.find(children, fn spec -> spec.id == Notify end)
  end

  describe "init/1 Signal.Notify child wiring" do
    test "passes :notify_url to Signal.Notify when signal_strategy is :notify" do
      notify_url = "postgres://direct_user:direct_pass@direct.example.com:5432/mydb"

      {:ok, {_flags, children}} =
        PgFlow.Supervisor.init(
          repo: SupervisorTestRepo,
          signal_strategy: :notify,
          notify_throttle_ms: 500,
          notify_url: notify_url
        )

      assert %{start: {Notify, :start_link, [opts]}} = find_notify_child(children)
      assert opts[:repo] == SupervisorTestRepo
      assert opts[:notify_throttle_ms] == 500
      assert opts[:notify_url] == notify_url
    end

    test "does not pass :notify_url credentials to any other child" do
      {:ok, {_flags, children}} =
        PgFlow.Supervisor.init(
          repo: SupervisorTestRepo,
          signal_strategy: :notify,
          notify_url: "postgres://direct_user:s3cret@direct.example.com:5432/mydb"
        )

      others = Enum.reject(children, &(&1.id == Notify))

      assert others != []
      refute inspect(others, limit: :infinity, printable_limit: :infinity) =~ "s3cret"
    end

    test "does not start Signal.Notify when signal_strategy is :polling even if :notify_url is set" do
      {:ok, {_flags, children}} =
        PgFlow.Supervisor.init(
          repo: SupervisorTestRepo,
          signal_strategy: :polling,
          notify_url: "postgres://direct_user:direct_pass@direct.example.com:5432/mydb"
        )

      assert find_notify_child(children) == nil
    end
  end
end
