defmodule Endurant.Integration.RetryPolicyTest do
  use Endurant.TestSupport.IntegrationCase

  defmodule RetryProbe do
    use Agent
    @spec start_link(keyword()) :: Agent.on_start()
    def start_link(opts) do
      name = Keyword.fetch!(opts, :name)
      Agent.start_link(fn -> %{} end, name: name)
    end

    @spec reset() :: :ok
    def reset do
      Agent.update(__MODULE__, fn _ -> %{} end)
    end

    @spec fail_always(term()) :: no_return()
    def fail_always(_key) do
      raise "always fail"
    end

    @spec fail_once(term()) :: no_return()
    def fail_once(_key) do
      raise "fail once"
    end

    @spec fail_twice_then_ok(term()) :: map() | no_return()
    def fail_twice_then_ok(key) do
      attempt =
        Agent.get_and_update(__MODULE__, fn state ->
          current = Map.get(state, key, 0) + 1
          {current, Map.put(state, key, current)}
        end)

      if attempt <= 2 do
        raise "fail twice"
      else
        %{ok: true, key: key}
      end
    end
  end

  setup do
    {:ok, _pid} = start_supervised({RetryProbe, name: RetryProbe})
    :ok = RetryProbe.reset()
    :ok
  end

  test("max attempts exhausted marks execution failed", %{runtime_opts: runtime_opts}) do
    workflow_module =
      quote do
        defmodule Endurant.Integration.RetryPolicyTest.ExhaustedWorkflow do
          use Endurant.Workflow, version: "1"

          workflow do
            queue("orders")
            unique_id(fn %{id: id} -> "retry-exhausted:#{id}" end)
          end

          @impl Endurant.Workflow
          def run(_version, input) do
            task(
              nil,
              "failing_step",
              fn _ ->
                Endurant.Integration.RetryPolicyTest.RetryProbe.fail_always(input["id"])
              end,
              retry: [max_attempts: 2, backoff: :constant, base_ms: 10]
            )
          end
        end
      end

    Code.compile_quoted(workflow_module)

    assert {:ok, execution} =
             Endurant.insert(
               Endurant.Integration.RetryPolicyTest.ExhaustedWorkflow,
               %{id: "re-1"},
               instance: Keyword.fetch!(runtime_opts, :instance)
             )

    assert {:ok, %{status: :failed}} =
             PostgresHelper.wait_for_execution!(execution.id, 8000, runtime_opts)

    {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)
    assert Enum.count(events, &(&1.type == :task_failed)) == 2
    assert Enum.any?(events, &(&1.type == :execution_failed))
  end

  test("task retries by default before failing", %{runtime_opts: runtime_opts}) do
    workflow_module =
      quote do
        defmodule Endurant.Integration.RetryPolicyTest.DefaultRetryWorkflow do
          use Endurant.Workflow, version: "1"

          workflow do
            queue("orders")
            unique_id(fn %{id: id} -> "retry-default:#{id}" end)
          end

          @impl Endurant.Workflow
          def run(_version, input) do
            task(nil, "failing_step", fn _ ->
              Endurant.Integration.RetryPolicyTest.RetryProbe.fail_twice_then_ok(input["id"])
            end)
          end
        end
      end

    Code.compile_quoted(workflow_module)

    assert {:ok, execution} =
             Endurant.insert(
               Endurant.Integration.RetryPolicyTest.DefaultRetryWorkflow,
               %{id: "rd-1"},
               instance: Keyword.fetch!(runtime_opts, :instance)
             )

    assert {:ok, %{status: :completed, result: result}} =
             PostgresHelper.wait_for_execution!(execution.id, 8_000, runtime_opts)

    assert result == %{ok: true, key: "rd-1"}

    {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)
    assert Enum.count(events, &(&1.type == :task_failed)) == 2

    retry_wait_delays =
      events
      |> Enum.filter(&(&1.type == :execution_waiting))
      |> Enum.filter(fn event ->
        wait_key = event.payload["wait_key"] || event.payload[:wait_key]
        is_binary(wait_key) and String.starts_with?(wait_key, "failing_step:")
      end)
      |> Enum.map(fn event -> event.payload["delay_ms"] || event.payload[:delay_ms] end)

    assert retry_wait_delays == [250, 500]
  end

  test("max attempts controls retry count", %{runtime_opts: runtime_opts}) do
    workflow_module =
      quote do
        defmodule Endurant.Integration.RetryPolicyTest.RetryableFalseWorkflow do
          use Endurant.Workflow, version: "1"

          workflow do
            queue("orders")
            unique_id(fn %{id: id} -> "retry-max-attempts:#{id}" end)
          end

          @impl Endurant.Workflow
          def run(_version, input) do
            task(
              nil,
              "failing_step",
              fn _ -> Endurant.Integration.RetryPolicyTest.RetryProbe.fail_once(input["id"]) end,
              retry: [max_attempts: 5, backoff: :constant, base_ms: 10]
            )
          end
        end
      end

    Code.compile_quoted(workflow_module)

    assert {:ok, execution} =
             Endurant.insert(
               Endurant.Integration.RetryPolicyTest.RetryableFalseWorkflow,
               %{id: "rf-1"},
               instance: Keyword.fetch!(runtime_opts, :instance)
             )

    assert {:ok, %{status: :failed}} =
             PostgresHelper.wait_for_execution!(execution.id, 8000, runtime_opts)

    {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)
    assert Enum.count(events, &(&1.type == :task_failed)) == 5
  end

  test("exponential backoff emits increasing retry waits", %{runtime_opts: runtime_opts}) do
    workflow_module =
      quote do
        defmodule Endurant.Integration.RetryPolicyTest.ExponentialWorkflow do
          use Endurant.Workflow, version: "1"

          workflow do
            queue("orders")
            unique_id(fn %{id: id} -> "retry-exponential:#{id}" end)
          end

          @impl Endurant.Workflow
          def run(_version, input) do
            task(
              nil,
              "unstable_step",
              fn _ ->
                Endurant.Integration.RetryPolicyTest.RetryProbe.fail_twice_then_ok(input["id"])
              end,
              retry: [max_attempts: 3, backoff: :exponential, base_ms: 40, max_ms: 1000]
            )
          end
        end
      end

    Code.compile_quoted(workflow_module)

    assert {:ok, execution} =
             Endurant.insert(
               Endurant.Integration.RetryPolicyTest.ExponentialWorkflow,
               %{id: "rx-1"},
               instance: Keyword.fetch!(runtime_opts, :instance)
             )

    assert {:ok, %{status: :completed}} =
             PostgresHelper.wait_for_execution!(execution.id, 8000, runtime_opts)

    {:ok, events} = PostgresHelper.history(execution.id, runtime_opts)

    retry_wait_delays =
      events
      |> Enum.filter(&(&1.type == :execution_waiting))
      |> Enum.filter(fn event ->
        wait_key = event.payload["wait_key"] || event.payload[:wait_key]
        is_binary(wait_key) and String.starts_with?(wait_key, "unstable_step:")
      end)
      |> Enum.map(fn event -> event.payload["delay_ms"] || event.payload[:delay_ms] end)

    assert retry_wait_delays == ~c"(P"
  end

  test("invalid retry max_attempts fails with a clear error", %{runtime_opts: runtime_opts}) do
    workflow_module =
      quote do
        defmodule Endurant.Integration.RetryPolicyTest.InvalidMaxAttemptsWorkflow do
          use Endurant.Workflow, version: "1"

          workflow do
            queue("orders")
            unique_id(fn %{id: id} -> "retry-invalid-max:#{id}" end)
          end

          @impl Endurant.Workflow
          def run(_version, _input) do
            task(nil, "invalid_retry", fn _ -> :ok end, retry: [max_attempts: 0])
          end
        end
      end

    Code.compile_quoted(workflow_module)

    assert {:ok, execution} =
             Endurant.insert(
               Endurant.Integration.RetryPolicyTest.InvalidMaxAttemptsWorkflow,
               %{id: "rim-1"},
               instance: Keyword.fetch!(runtime_opts, :instance)
             )

    # A wrong option is fixed in code, so the execution must stay retryable.
    assert workflow_error_message!(execution.id, runtime_opts) =~
             ":retry[:max_attempts] must be a positive integer"
  end

  test("invalid retry backoff fails with a clear error", %{runtime_opts: runtime_opts}) do
    workflow_module =
      quote do
        defmodule Endurant.Integration.RetryPolicyTest.InvalidBackoffWorkflow do
          use Endurant.Workflow, version: "1"

          workflow do
            queue("orders")
            unique_id(fn %{id: id} -> "retry-invalid-backoff:#{id}" end)
          end

          @impl Endurant.Workflow
          def run(_version, input) do
            task(
              nil,
              "invalid_retry",
              fn _ -> Endurant.Integration.RetryPolicyTest.RetryProbe.fail_once(input["id"]) end,
              retry: [max_attempts: 2, backoff: :random]
            )
          end
        end
      end

    Code.compile_quoted(workflow_module)

    assert {:ok, execution} =
             Endurant.insert(
               Endurant.Integration.RetryPolicyTest.InvalidBackoffWorkflow,
               %{id: "rib-1"},
               instance: Keyword.fetch!(runtime_opts, :instance)
             )

    # A wrong option is fixed in code, so the execution must stay retryable.
    assert workflow_error_message!(execution.id, runtime_opts) =~
             ":retry[:backoff] must be :constant or :exponential"
  end

  defp workflow_error_message!(execution_id, runtime_opts, attempts \\ 200) do
    {:ok, events} = PostgresHelper.history(execution_id, runtime_opts)

    case Enum.find(events, &(&1.type == :execution_workflow_errored)) do
      nil when attempts > 0 ->
        Process.sleep(25)
        workflow_error_message!(execution_id, runtime_opts, attempts - 1)

      %{payload: payload} ->
        inspect(payload)
    end
  end
end
