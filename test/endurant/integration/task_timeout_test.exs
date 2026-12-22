defmodule Endurant.Integration.TaskTimeoutTest do
  use Endurant.TestSupport.IntegrationCase

  defmodule CustomError do
    # No :message field, so only the module can be restored on replay.
    defexception [:code]

    @impl true
    def message(error), do: "custom error #{error.code}"
  end

  defmodule TaskWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      workflow_error_retry(base_ms: 60_000, max_ms: 60_000)
      # Release the executor at every wait, so what follows runs as a replay.
      cached_ttl_ms(1)
      unique_id(fn input -> "task-timeout:#{input["id"]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      %{body: body, opts: opts} = :persistent_term.get({__MODULE__, input["id"]})

      if input["rescue"] do
        error =
          try do
            run_task(input["mode"], body, opts)
          rescue
            error -> inspect(error.__struct__)
          end

        first_run = task(error, "first_run", & &1)
        sleep("pause", 20)
        %{"first_run" => first_run, "replay" => error}
      else
        run_task(input["mode"], body, opts)
      end
    end

    defp run_task("sync", body, opts), do: task(nil, "work", body, opts)
    defp run_task("async", body, opts), do: task_await(task_async(nil, "work", body, opts))

    defp run_task("stream", body, opts) do
      [{"work", result}] = Enum.to_list(task_async_stream([nil], fn _ -> "work" end, body, opts))
      result
    end
  end

  @fast_retry [max_attempts: 2, base_ms: 10, backoff: :constant]

  for mode <- ["sync", "async", "stream"] do
    test "a hung #{mode} task is stopped on every attempt and then fails", %{runtime_opts: opts} do
      test = self()

      execution_id =
        start(unquote(mode), opts, [timeout_ms: 50, retry: @fast_retry], fn _ ->
          send(test, {:body, self()})
          Process.sleep(:infinity)
        end)

      assert {:ok, %{status: :failed, result: error}} =
               PostgresHelper.wait_for_execution!(execution_id, 5_000, opts)

      assert error["module"] == "Endurant.TaskTimeoutError"
      assert error["message"] =~ ~s(task "work" did not finish within 50 ms)
      assert count(execution_id, :task_started, opts) == 2
      assert count(execution_id, :task_failed, opts) == 2

      for _ <- 1..2 do
        assert_received {:body, pid}
        refute Process.alive?(pid)
      end
    end

    test "a #{mode} task that finishes after a timed out attempt succeeds", %{runtime_opts: opts} do
      calls = :counters.new(1, [])

      execution_id =
        start(unquote(mode), opts, [timeout_ms: 200, retry: @fast_retry], fn _ ->
          :counters.add(calls, 1, 1)
          if :counters.get(calls, 1) == 1, do: Process.sleep(:infinity)
          %{"call" => :counters.get(calls, 1)}
        end)

      assert {:ok, %{status: :completed}} =
               PostgresHelper.wait_for_execution!(execution_id, 5_000, opts)

      assert :counters.get(calls, 1) == 2
    end
  end

  for mode <- ["sync", "async"] do
    test "a non-retryable error fails a #{mode} task at once", %{runtime_opts: opts} do
      cases = [
        {[], fn _ -> raise Endurant.NonRetryableError, "declined" end},
        {[retry: [non_retryable: [CustomError]]], fn _ -> raise CustomError, code: 7 end}
      ]

      for {{task_opts, body}, index} <- Enum.with_index(cases) do
        execution_id = start(unquote(mode), opts, task_opts, body, %{"index" => index})

        assert {:ok, %{status: :failed, result: error}} =
                 PostgresHelper.wait_for_execution!(execution_id, 5_000, opts)

        assert error["message"] in ["declined", "custom error 7"]
        assert count(execution_id, :task_started, opts) == 1
      end
    end

    test "a rescued #{mode} failure is the same error on replay, without a new attempt", %{
      runtime_opts: opts
    } do
      execution_id =
        start(
          unquote(mode),
          opts,
          [retry: [non_retryable: [CustomError]]],
          fn _ -> raise CustomError, code: 7 end,
          %{"rescue" => true}
        )

      assert {:ok, %{status: :completed}} =
               PostgresHelper.wait_for_execution!(execution_id, 5_000, opts)

      {:ok, events} = PostgresHelper.history(execution_id, opts)
      %{payload: %{"result" => result}} = Enum.find(events, &(&1.type == :execution_completed))

      assert result == %{
               "first_run" => inspect(CustomError),
               "replay" => inspect(CustomError)
             }

      starts = Enum.filter(events, &(&1.type == :task_started))
      assert Enum.count(starts, &(&1.payload["task"] == "work")) == 1
    end

    test "a #{mode} retry keeps its backoff when the worker dies", %{runtime_opts: opts} do
      test = self()
      calls = :counters.new(1, [])
      task_opts = [retry: [max_attempts: 2, base_ms: 1_500, backoff: :constant]]

      execution_id =
        start(unquote(mode), opts, task_opts, fn _ ->
          :counters.add(calls, 1, 1)
          send(test, {:attempt, DateTime.utc_now()})
          if :counters.get(calls, 1) == 1, do: raise("first attempt")
          %{"done" => true}
        end)

      assert wait_until(fn -> count(execution_id, :task_failed, opts) == 1 end)
      kill_executor!(execution_id, opts)

      assert {:ok, %{status: :completed}} =
               PostgresHelper.wait_for_execution!(execution_id, 8_000, opts)

      assert_received {:attempt, _first}
      assert_received {:attempt, second}

      {:ok, events} = PostgresHelper.history(execution_id, opts)
      failed = Enum.find(events, &(&1.type == :task_failed))
      {:ok, retry_at, _} = DateTime.from_iso8601(failed.payload["retry_at"])
      assert DateTime.compare(second, retry_at) != :lt
    end
  end

  test "the task body is stopped when its executor is killed", %{runtime_opts: opts} do
    test = self()

    start("sync", opts, [timeout_ms: 60_000], fn _ ->
      send(test, {:body, self(), hd(Process.get(:"$callers"))})
      Process.sleep(:infinity)
    end)

    assert_receive {:body, body, executor}, 5_000
    ref = Process.monitor(body)
    Process.exit(executor, :kill)
    assert_receive {:DOWN, ^ref, :process, ^body, :killed}, 1_000
  end

  test "a killed body fails the attempt instead of the executor", %{runtime_opts: opts} do
    execution_id =
      start("sync", opts, [timeout_ms: 5_000, retry: [max_attempts: 1]], fn _ ->
        Process.exit(self(), :kill)
      end)

    assert {:ok, %{status: :failed}} =
             PostgresHelper.wait_for_execution!(execution_id, 5_000, opts)

    assert count(execution_id, :task_failed, opts) == 1
  end

  test "a task with a timeout explains that it cannot call other steps", %{runtime_opts: opts} do
    execution_id =
      start("sync", opts, [timeout_ms: 5_000, retry: [max_attempts: 1]], fn _ ->
        Endurant.Workflow.sleep("inner", 10)
      end)

    assert {:ok, %{status: :failed, result: error}} =
             PostgresHelper.wait_for_execution!(execution_id, 5_000, opts)

    assert error["message"] =~ "no :timeout_ms"
  end

  test "a misspelled option stops the execution before the task runs", %{runtime_opts: opts} do
    execution_id = start("sync", opts, [timeout: 50], fn _ -> :ok end)

    assert wait_until(fn ->
             Endurant.Executions.get(execution_id, opts).status == :workflow_error
           end)

    assert count(execution_id, :task_started, opts) == 0
    {:ok, events} = PostgresHelper.history(execution_id, opts)
    errored = Enum.find(events, &(&1.type == :execution_workflow_errored))
    assert inspect(errored.payload) =~ "unknown task option(s) [:timeout]"
  end

  defp start(mode, runtime_opts, task_opts, body, input \\ %{}) do
    id = Ecto.UUID.generate()
    :persistent_term.put({TaskWorkflow, id}, %{body: body, opts: task_opts})
    on_exit(fn -> :persistent_term.erase({TaskWorkflow, id}) end)

    {:ok, execution} =
      Endurant.insert(TaskWorkflow, Map.merge(input, %{"id" => id, "mode" => mode}),
        instance: Keyword.fetch!(runtime_opts, :instance)
      )

    execution.id
  end

  defp count(execution_id, type, runtime_opts) do
    {:ok, events} = PostgresHelper.history(execution_id, runtime_opts)
    Enum.count(events, &(&1.type == type))
  end

  # Kills the process holding the execution and lets its lease expire, as
  # after a crash of the node.
  defp kill_executor!(execution_id, runtime_opts) do
    supervisor = Endurant.Supervisor.supervisor_pid(Keyword.fetch!(runtime_opts, :instance))

    for {_id, pid, _type, [Endurant.QueueManager]} <- Supervisor.which_children(supervisor) do
      state = :sys.get_state(pid)

      for {_ref, %{execution_id: ^execution_id, pid: executor}} <-
            Map.to_list(state.running) ++ Map.to_list(state.cached) do
        Process.exit(executor, :kill)
      end
    end

    PostgresHelper.Repo.query!(
      "UPDATE #{runtime_opts[:prefix]}.endurant_executions " <>
        "SET locked_until = timezone('UTC', now()) - interval '1 second' " <>
        "WHERE id = $1 AND locked_until IS NOT NULL",
      [Ecto.UUID.dump!(execution_id)],
      log: false
    )
  end

  defp wait_until(fun, attempts \\ 200) do
    cond do
      fun.() ->
        true

      attempts == 0 ->
        false

      true ->
        Process.sleep(25)
        wait_until(fun, attempts - 1)
    end
  end
end
