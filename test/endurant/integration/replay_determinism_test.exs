defmodule Endurant.Integration.ReplayDeterminismTest do
  use Endurant.TestSupport.IntegrationCase

  # The workflows below read the "deployed code" from a persistent term, so a
  # test can change it while an execution is waiting and force a replay.
  @code_key {__MODULE__, :code}

  defmodule ChangingWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      # Release the executor at the sleep, so the rest runs as a replay.
      cached_ttl_ms(1)
      workflow_error_retry(base_ms: 50, max_ms: 50, backoff: :constant)
      unique_id(fn input -> "changing:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      code = :persistent_term.get({Endurant.Integration.ReplayDeterminismTest, :code}, :original)

      first_name = if code == :renamed, do: "charge_v2", else: "charge"
      first_input = if code == :changed_input, do: %{"amount" => 2}, else: %{"amount" => 1}

      charged = task(first_input, first_name, fn i -> %{"charged" => i["amount"]} end)

      sleep("pause", 300)

      if code != :removed_step do
        task(charged, "receipt", fn c -> %{"receipt_for" => c["charged"]} end)
      end

      %{"id" => input["id"], "charged" => charged}
    end
  end

  defmodule SteadyWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      cached_ttl_ms(1)
      unique_id(fn input -> "steady:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, _input) do
      outer =
        task(%{"n" => 1}, "outer", fn i ->
          inner = task(i, "inner", fn j -> %{"n" => j["n"] + 1} end)
          %{"n" => inner["n"] + 1}
        end)

      handle = task_async(outer, "async", fn o -> %{"n" => o["n"] + 1} end)

      streamed =
        [1, 2, 3]
        |> task_async_stream(fn item -> "item:#{item}" end, fn item -> item * 10 end,
          max_concurrency: 2
        )
        |> Enum.to_list()
        |> Enum.sort()

      async = task_await(handle)

      # Read the history length, and keep what the first run saw.
      seen = history_length()
      first_seen = task(seen, "record_seen", fn s -> s end)

      sleep("pause", 20)

      after_sleep = task(async, "after_sleep", fn a -> a end)

      %{
        "outer" => outer,
        "async" => async,
        "streamed" => Enum.map(streamed, fn {key, value} -> [key, value] end),
        "after_sleep" => after_sleep,
        "first_seen" => first_seen,
        "replay_seen" => seen
      }
    end
  end

  defmodule DuplicateNameWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      workflow_error_retry(base_ms: 50, max_ms: 50, backoff: :constant)
      unique_id(fn input -> "duplicate:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      code = :persistent_term.get({Endurant.Integration.ReplayDeterminismTest, :code}, :original)
      second = if code == :fixed, do: "step:2", else: "step"

      case input["kind"] do
        "task" ->
          task(1, "step", fn i -> i end)
          task(2, second, fn i -> i end)

        "sleep" ->
          sleep("step", 1)
          sleep(second, 1)

        "child" ->
          child_workflow("step", __MODULE__, %{"id" => "c1", "kind" => "leaf"})
          child_workflow(second, __MODULE__, %{"id" => "c2", "kind" => "leaf"})

        "nested" ->
          task(nil, "outer", fn _ ->
            task(1, "step", fn i -> i end)
            task(2, second, fn i -> i end)
          end)

        "leaf" ->
          :ok
      end

      %{"done" => true}
    end
  end

  setup do
    :persistent_term.put(@code_key, :original)
    on_exit(fn -> :persistent_term.erase(@code_key) end)
    :ok
  end

  test "unchanged code replays nested, async and stream steps without complaint", %{
    runtime_opts: runtime_opts
  } do
    {:ok, execution} =
      Endurant.insert(SteadyWorkflow, %{"id" => "s1"},
        instance: Keyword.fetch!(runtime_opts, :instance)
      )

    assert {:ok, %{status: :completed, result: result}} =
             PostgresHelper.wait_for_execution!(execution.id, 5_000, runtime_opts)

    assert result.outer == %{n: 3}
    assert result.async == %{n: 4}
    assert result.after_sleep == %{n: 4}
    assert result.streamed == [["item:1", 10], ["item:2", 20], ["item:3", 30]]

    # The test helper reads results with atom keys.
    # The part after the sleep ran as a replay: history_length/0 returned what
    # the first run saw, not the (larger) current total.
    assert is_integer(result.first_seen) and result.first_seen > 0
    assert result.replay_seen == result.first_seen

    {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)

    steps =
      events
      |> Enum.filter(&(&1.type == :task_started))
      |> Enum.map(&{&1.payload["task"], &1.payload["step"]})

    assert {"outer", "1"} in steps
    assert {"inner", "1.1"} in steps
    assert {"async", "2"} in steps
    assert {"item:1", "3"} in steps
    assert {"item:3", "5"} in steps
    assert {"record_seen", "6"} in steps
  end

  for {code, message} <- [
        renamed: "history recorded task \"charge\", but the workflow called task \"charge_v2\"",
        changed_input: "task \"charge\" was called with different input",
        removed_step: "history continues with task \"receipt\""
      ] do
    test "a replay that does not match history stops the execution (#{code})", %{
      runtime_opts: runtime_opts
    } do
      id = Atom.to_string(unquote(code))

      {:ok, execution} =
        Endurant.insert(ChangingWorkflow, %{"id" => id},
          instance: Keyword.fetch!(runtime_opts, :instance)
        )

      if unquote(code) == :removed_step do
        # The step must exist in history before it can go missing.
        assert {:ok, %{status: :completed}} =
                 PostgresHelper.wait_for_execution!(execution.id, 5_000, runtime_opts)

        :persistent_term.put(@code_key, :removed_step)
        rerun_from_history!(execution.id, runtime_opts)
      else
        # Deploy the change while the execution sleeps.
        wait_for_status!(execution.id, [:waiting], runtime_opts)
        :persistent_term.put(@code_key, unquote(code))
      end

      assert {:workflow_error, error} = wait_for_error!(execution.id, runtime_opts)
      assert error["module"] == "Endurant.NondeterminismError"
      assert error["message"] =~ unquote(message)

      # Rolling back the deploy lets the automatic retry finish the execution.
      :persistent_term.put(@code_key, :original)

      assert {:ok, %{status: :completed, result: %{charged: %{charged: 1}}}} =
               PostgresHelper.wait_for_execution!(execution.id, 5_000, runtime_opts)
    end
  end

  for kind <- ["task", "sleep", "child", "nested"] do
    test "using a #{kind} name twice in one run is a retryable workflow error", %{
      runtime_opts: runtime_opts
    } do
      {:ok, execution} =
        Endurant.insert(DuplicateNameWorkflow, %{"id" => unquote(kind), "kind" => unquote(kind)},
          instance: Keyword.fetch!(runtime_opts, :instance)
        )

      assert {:workflow_error, error} = wait_for_error!(execution.id, runtime_opts)
      assert error["module"] == "Endurant.DuplicateStepError"
      assert error["message"] =~ "is used more than once in this workflow run"

      # Let it retry past the default task attempt limit before fixing the code.
      Process.sleep(500)
      :persistent_term.put(@code_key, :fixed)

      assert {:ok, %{status: :completed, result: %{done: true}}} =
               PostgresHelper.wait_for_execution!(execution.id, 5_000, runtime_opts)

      {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)
      refute Enum.any?(events, &(&1.type == :task_failed))
    end
  end

  # Replays a completed execution from the start, as a crash before the final
  # write would.
  defp rerun_from_history!(execution_id, runtime_opts) do
    prefix = Keyword.fetch!(runtime_opts, :prefix)

    PostgresHelper.Repo.query!(
      "DELETE FROM #{prefix}.endurant_events WHERE execution_id = $1 AND type = 'execution_completed'",
      [Ecto.UUID.dump!(execution_id)],
      log: false
    )

    PostgresHelper.Repo.query!(
      """
      UPDATE #{prefix}.endurant_executions
      SET status = 'pending', completed_at = NULL, locked_by = NULL, locked_until = NULL
      WHERE id = $1
      """,
      [Ecto.UUID.dump!(execution_id)],
      log: false
    )
  end

  # Returns `{status, error}` once the execution has failed or errored.
  defp wait_for_error!(execution_id, runtime_opts) do
    execution = wait_for_status!(execution_id, [:failed, :workflow_error], runtime_opts)

    error =
      case execution.status do
        :workflow_error ->
          get_in(execution.metadata, ["endurant", "workflow_error", "last_error"])

        :failed ->
          {:ok, events} = PostgresHelper.history(execution_id, runtime_opts)
          Enum.find_value(events, &(&1.type == :execution_failed && &1.payload["error"]))
      end

    {execution.status, error}
  end

  defp wait_for_status!(execution_id, statuses, runtime_opts, timeout \\ 5_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    do_wait_for_status!(execution_id, statuses, runtime_opts, deadline)
  end

  defp do_wait_for_status!(execution_id, statuses, runtime_opts, deadline) do
    execution = Endurant.Executions.get(execution_id, runtime_opts)

    cond do
      execution.status in statuses ->
        execution

      System.monotonic_time(:millisecond) > deadline ->
        flunk("execution stayed #{inspect(execution.status)}, expected #{inspect(statuses)}")

      true ->
        Process.sleep(10)
        do_wait_for_status!(execution_id, statuses, runtime_opts, deadline)
    end
  end
end
