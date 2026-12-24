defmodule Endurant.Integration.ClaimIndexTest do
  use Endurant.TestSupport.IntegrationCase

  alias Endurant.Executions
  alias Endurant.TestSupport.PostgresHelper.Repo

  setup %{prefix: prefix} do
    # A queue the engine of this test does not poll.
    insert = fn status, count, age ->
      Repo.query!("""
      INSERT INTO #{prefix}.endurant_executions
        (id, unique_id, queue, workflow_name, input, status, inserted_at)
      SELECT gen_random_uuid(), '#{status}:' || n, 'backlog', 'W', '{}', '#{status}',
             timezone('UTC', now()) - interval '#{age}' + n * interval '1 millisecond'
      FROM generate_series(1, #{count}) n
      """)
    end

    insert.("pending", 500, "2 hours")
    insert.("abandoned", 2, "1 hour")
    :ok
  end

  defp unique_ids(claimed, prefix) do
    for %{id: id} <- claimed do
      %{rows: [[unique_id]]} =
        Repo.query!("SELECT unique_id FROM #{prefix}.endurant_executions WHERE id = $1", [
          Ecto.UUID.dump!(id)
        ])

      unique_id
    end
  end

  test "abandoned executions are claimed first, then the oldest pending ones", ctx do
    claimed = Executions.claim_pending(:backlog, 4, "worker", 60_000, ctx.runtime_opts)

    assert claimed |> unique_ids(ctx.prefix) |> Enum.sort() ==
             ["abandoned:1", "abandoned:2", "pending:1", "pending:2"]
  end

  test "a claim reads the backlog in index order instead of sorting it", ctx do
    test_pid = self()
    handler = "claim-index-#{System.unique_integer([:positive])}"
    event = Repo.config() |> Keyword.get(:telemetry_prefix) |> Kernel.++([:query])

    :telemetry.attach(
      handler,
      event,
      fn _event, _measurements, meta, _config ->
        if self() == test_pid and meta.query =~ "WITH candidate" do
          send(test_pid, {:claim_sql, meta.query, meta.params})
        end
      end,
      nil
    )

    Executions.claim_pending(:backlog, 1, "worker", 60_000, ctx.runtime_opts)
    :telemetry.detach(handler)
    assert_received {:claim_sql, sql, params}

    {:ok, plan} =
      Repo.transaction(fn ->
        # Only sorts when no index provides the order.
        Repo.query!("SET LOCAL enable_sort = off")
        Repo.query!("EXPLAIN " <> sql, params).rows |> List.flatten() |> Enum.join("\n")
      end)

    assert plan =~ "endurant_executions_claim_pending_idx"
    refute plan =~ "Sort"
  end
end
