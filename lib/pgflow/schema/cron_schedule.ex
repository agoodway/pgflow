defmodule PgFlow.Schema.CronSchedule do
  @moduledoc """
  Schema for the pgflow.cron_schedules table.

  Represents a recurring cron schedule managed by the Elixir cron backend.
  Intentionally omits a foreign key to `pgflow.flows` so schedules survive
  local flow recompilation, matching `pg_cron`'s `cron.job` semantics.
  """
  use Ecto.Schema
  import Ecto.Changeset

  alias PgFlow.Type.JSON

  @type t :: %__MODULE__{}

  @schema_prefix "pgflow"
  @primary_key {:flow_slug, :string, autogenerate: false}

  schema "cron_schedules" do
    field(:cron_expression, :string)
    field(:input, JSON, default: %{})
    field(:timezone, :string, default: "Etc/UTC")
    field(:active, :boolean, default: true)
    field(:next_run_at, :utc_datetime_usec)
    field(:last_run_at, :utc_datetime_usec)
    field(:last_run_id, :binary_id)

    timestamps(type: :utc_datetime_usec)
  end

  @doc false
  def changeset(schedule, attrs) do
    schedule
    |> cast(attrs, [
      :flow_slug,
      :cron_expression,
      :input,
      :timezone,
      :active,
      :next_run_at,
      :last_run_at,
      :last_run_id,
      :inserted_at,
      :updated_at
    ])
    |> validate_required([:flow_slug, :cron_expression, :input, :timezone, :active])
  end
end
