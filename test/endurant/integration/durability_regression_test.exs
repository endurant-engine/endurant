defmodule Endurant.Integration.DurabilityRegressionTest do
  use Endurant.TestSupport.IntegrationCase

  defmodule ManualWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("manual")
      unique_id(fn input -> "durability-manual:#{input[:id] || input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, _input), do: :ok
  end

  defmodule CappedWorkflowError do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      workflow_error_retry(base_ms: 10, max_ms: 10, max_attempts: 3, backoff: :constant)
      unique_id(fn input -> "durability-capped:#{input[:id] || input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, _input), do: raise("orchestration keeps failing")
  end

  defmodule KilledAsyncWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn input -> "durability-killed:#{input[:id] || input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      handle =
        task_async(
          input,
          "dies",
          fn _ -> Process.exit(self(), :kill) end,
          retry: [max_attempts: 1]
        )

      task_await_many([handle])
    end
  end

  defmodule SignalWaitWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn input -> "durability-signal-wait:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, _input), do: %{"signal" => wait_signal("go")}
  end

  defmodule QuickWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn input -> "durability-quick:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, _input), do: %{"done" => true}
  end

  defmodule ChildWaitWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn input -> "durability-child-wait:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      %{"child" => child_workflow("child", SignalWaitWorkflow, %{"id" => input["id"]})}
    end
  end

  test "a wake-up without a child event does not block the queue or lose the child result", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    {:ok, parent} = Endurant.insert(ChildWaitWorkflow, %{"id" => "p"}, instance: engine_name)
    wait_until_waiting!(parent.id, 1, runtime_opts)

    :ok = Endurant.Executions.mark_continuable(parent.id, runtime_opts)

    # It goes back to a real wait. The queue has one slot, which must be free
    # for the child to finish.
    wait_until_waiting!(parent.id, 2, runtime_opts)
    child = "durability-signal-wait:p"
    :ok = Endurant.signal(child, "go", %{"n" => 1}, instance: engine_name)

    assert {:ok, %{status: :completed, result: %{child: %{signal: %{n: 1}}}}} =
             PostgresHelper.wait_for_execution!(parent.id, 5_000, runtime_opts)
  end

  test "a wake-up without a signal does not block the queue or lose the next signal", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    {:ok, waiter} = Endurant.insert(SignalWaitWorkflow, %{"id" => "w"}, instance: engine_name)
    wait_until_waiting!(waiter.id, 1, runtime_opts)

    :ok = Endurant.Executions.mark_continuable(waiter.id, runtime_opts)

    # It goes back to a real wait. The queue has one slot, which must be free.
    wait_until_waiting!(waiter.id, 2, runtime_opts)
    {:ok, quick} = Endurant.insert(QuickWorkflow, %{"id" => "q"}, instance: engine_name)

    assert {:ok, %{status: :completed}} =
             PostgresHelper.wait_for_execution!(quick.id, 5_000, runtime_opts)

    :ok = Endurant.Executions.record_signal(waiter.id, "go", %{"n" => 1}, runtime_opts)

    assert {:ok, %{status: :completed, result: %{signal: %{n: 1}}}} =
             PostgresHelper.wait_for_execution!(waiter.id, 5_000, runtime_opts)
  end

  test "each claim gets its own lease token, so a stale executor cannot write", %{
    runtime_opts: runtime_opts
  } do
    {:ok, execution} = Endurant.Executions.insert(ManualWorkflow, %{id: "lease"}, runtime_opts)

    [%{worker_id: first_token}] =
      Endurant.Executions.claim_pending(:manual, 1, "node-a:manual", 30_000, runtime_opts)

    assert String.starts_with?(first_token, "node-a:manual:")

    # The first executor's lease expires and the same node reclaims it.
    force_lock_expired!(execution.id, runtime_opts)
    Endurant.Executions.recover_expired_locks(10, Keyword.put(runtime_opts, :queue, :manual))

    [%{worker_id: second_token}] =
      Endurant.Executions.claim_pending(:manual, 1, "node-a:manual", 30_000, runtime_opts)

    assert first_token != second_token

    assert {:error, :not_running} =
             Endurant.Events.append_if_running_owned(
               execution.id,
               first_token,
               :task_started,
               %{task: "x", task_run_id: Ecto.UUID.generate()},
               runtime_opts
             )

    assert {:error, :not_running} =
             Endurant.Executions.mark_completed_owned(
               execution.id,
               first_token,
               %{},
               runtime_opts
             )

    assert :ok =
             Endurant.Events.append_if_running_owned(
               execution.id,
               second_token,
               :task_started,
               %{task: "x", task_run_id: Ecto.UUID.generate()},
               runtime_opts
             )
  end

  test "a signal recorded while running prevents the executor from sleeping on it", %{
    runtime_opts: runtime_opts
  } do
    {:ok, execution} = Endurant.Executions.insert(ManualWorkflow, %{id: "sig"}, runtime_opts)

    [%{worker_id: token}] =
      Endurant.Executions.claim_pending(:manual, 1, "node-a:manual", 30_000, runtime_opts)

    # The workflow read its history up to here and found no signal...
    loaded_seq = max_sequence(execution.id, runtime_opts)

    # ...then the signal arrives while the row is still `running` (no wake-up).
    assert :ok = Endurant.Executions.record_signal(execution.id, "go", %{}, runtime_opts)

    assert {:error, :signal_available} =
             Endurant.Executions.mark_waiting_with_event_owned(
               execution.id,
               token,
               "go",
               Keyword.put(runtime_opts, :after_signal_seq, loaded_seq)
             )

    assert %{status: :running} = Endurant.Executions.get(execution.id, runtime_opts)

    # A different signal name does not block waiting.
    assert :ok =
             Endurant.Executions.mark_waiting_with_event_owned(
               execution.id,
               token,
               "other",
               Keyword.put(runtime_opts, :after_signal_seq, loaded_seq)
             )
  end

  test "workflow_error max_attempts is honoured across automatic retries", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    {:ok, execution} =
      Endurant.insert(CappedWorkflowError, %{id: "cap3"}, instance: engine_name)

    wait_until_attempts!(execution.id, 3, runtime_opts)

    # Parked: no further automatic attempts.
    Process.sleep(500)
    assert 3 == workflow_error_attempts(Endurant.Executions.get(execution.id, runtime_opts))
    _ = engine_name
  end

  test "a cancel interrupted before finalizing is finished by recovery", %{
    runtime_opts: runtime_opts
  } do
    {:ok, execution} = Endurant.Executions.insert(ManualWorkflow, %{id: "stuck"}, runtime_opts)

    # The canceller dies after `cancelling` was committed but before finalizing.
    assert {:ok, :finalize_now} = Endurant.Executions.request_cancel(execution.id, runtime_opts)
    assert %{status: :cancelling} = Endurant.Executions.get(execution.id, runtime_opts)

    Endurant.Executions.recover_expired_locks(10, Keyword.put(runtime_opts, :queue, :manual))

    assert %{status: :cancelled} = Endurant.Executions.get(execution.id, runtime_opts)
    {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)
    assert 1 == Enum.count(events, &(&1.type == :execution_cancelled))
  end

  test "retrying cancel finishes an unowned cancelling execution", %{
    runtime_opts: runtime_opts
  } do
    {:ok, execution} = Endurant.Executions.insert(ManualWorkflow, %{id: "retry"}, runtime_opts)

    assert {:ok, :finalize_now} = Endurant.Executions.request_cancel(execution.id, runtime_opts)
    assert :ok = Endurant.Executions.cancel(execution.id, runtime_opts)
    assert %{status: :cancelled} = Endurant.Executions.get(execution.id, runtime_opts)
  end

  test "a killed async worker fails the await instead of hanging", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    {:ok, execution} = Endurant.insert(KilledAsyncWorkflow, %{id: "k1"}, instance: engine_name)

    assert {:ok, %{status: status}} =
             PostgresHelper.wait_for_execution!(execution.id, 5_000, runtime_opts)

    assert status in [:failed, :workflow_error]
  end

  # Waits until the execution is `waiting` and has entered a wait `count` times.
  defp wait_until_waiting!(execution_id, count, runtime_opts, attempts \\ 200) do
    {:ok, events} = PostgresHelper.history(execution_id, runtime_opts)
    waits = Enum.count(events, &(&1.type == :execution_waiting))
    status = Endurant.Executions.get(execution_id, runtime_opts).status

    cond do
      status == :waiting and waits >= count ->
        :ok

      attempts == 0 ->
        flunk("execution is #{inspect(status)} after #{waits} wait(s), expected #{count}")

      true ->
        Process.sleep(25)
        wait_until_waiting!(execution_id, count, runtime_opts, attempts - 1)
    end
  end

  defp wait_until_attempts!(execution_id, count, runtime_opts, tries \\ 200) do
    execution = Endurant.Executions.get(execution_id, runtime_opts)

    cond do
      execution.status == :workflow_error and workflow_error_attempts(execution) == count ->
        :ok

      tries == 0 ->
        flunk("expected #{count} attempts, got: #{inspect(execution.metadata)}")

      true ->
        Process.sleep(25)
        wait_until_attempts!(execution_id, count, runtime_opts, tries - 1)
    end
  end

  defp workflow_error_attempts(%{metadata: metadata}) do
    get_in(metadata, ["endurant", "workflow_error", "attempts"])
  end

  defp max_sequence(execution_id, runtime_opts) do
    {:ok, events} = PostgresHelper.history(execution_id, runtime_opts)
    events |> Enum.map(& &1.sequence) |> Enum.max(fn -> 0 end)
  end

  defp force_lock_expired!(execution_id, runtime_opts) do
    prefix = Keyword.fetch!(runtime_opts, :prefix)

    PostgresHelper.Repo.query!(
      "UPDATE #{prefix}.endurant_executions SET locked_until = timezone('UTC', now()) - interval '1 second' WHERE id = $1",
      [Ecto.UUID.dump!(execution_id)],
      log: false
    )
  end
end
