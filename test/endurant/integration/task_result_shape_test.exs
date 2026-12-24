defmodule Endurant.Integration.TaskResultShapeTest do
  use Endurant.TestSupport.IntegrationCase

  defmodule ShapeWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      # Release the executor at the sleep, so the second part runs as a replay.
      cached_ttl_ms(1)
      unique_id(fn input -> "shape:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, _input) do
      result = task(nil, "produce", fn _ -> %{status: :ok, at: ~U[2026-01-01 00:00:00Z]} end)

      async_result =
        task_await(task_async(nil, "produce_async", fn _ -> %{kind: :async, n: 1} end))

      # Persist what the first run saw, before the replay.
      first_run = task({result, async_result}, "record_first_run", fn {r, a} -> [r, a] end)

      sleep("pause", 20)

      %{"first_run" => first_run, "replay" => [result, async_result]}
    end
  end

  defmodule TupleWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn input -> "tuple:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      case input["mode"] do
        "async" -> task_await(task_async(nil, "tuple_async", fn _ -> {:ok, 1} end))
        _ -> task(nil, "tuple", fn _ -> {:ok, 1} end)
      end
    end
  end

  test "a task returns the same JSON shape on the first run and on replay", %{
    runtime_opts: runtime_opts
  } do
    {:ok, execution} =
      Endurant.insert(ShapeWorkflow, %{"id" => "s1"},
        instance: Keyword.fetch!(runtime_opts, :instance)
      )

    assert {:ok, %{status: :completed}} =
             PostgresHelper.wait_for_execution!(execution.id, 5_000, runtime_opts)

    {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)
    completed = Enum.find(events, &(&1.type == :execution_completed))
    result = completed.payload["result"]

    expected = [
      %{"status" => "ok", "at" => "2026-01-01T00:00:00Z"},
      %{"kind" => "async", "n" => 1}
    ]

    assert result["first_run"] == expected
    assert result["replay"] == expected
  end

  for mode <- ["sync", "async"] do
    test "a #{mode} task returning a non-JSON value fails without retrying", %{
      runtime_opts: runtime_opts
    } do
      {:ok, execution} =
        Endurant.insert(TupleWorkflow, %{"id" => unquote(mode), "mode" => unquote(mode)},
          instance: Keyword.fetch!(runtime_opts, :instance)
        )

      assert {:ok, %{status: :failed, result: error}} =
               PostgresHelper.wait_for_execution!(execution.id, 5_000, runtime_opts)

      assert error["message"] =~ "cannot be stored as JSON"

      {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)
      assert 1 == Enum.count(events, &(&1.type == :task_started))
      assert 1 == Enum.count(events, &(&1.type == :task_failed))
    end
  end
end
