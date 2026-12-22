defmodule Endurant.Integration.SignalIdTest do
  use Endurant.TestSupport.IntegrationCase

  alias Endurant.TestSupport.PostgresHelper.Repo

  defmodule TwoSignals do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn input -> "signal-id:#{input["id"] || input[:id]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, _input) do
      %{"got" => [wait_signal("go"), wait_signal("go")]}
    end
  end

  defmodule Continuing do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn input -> "signal-id:#{input["id"] || input[:id]}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      got = Map.get(input, "got", []) ++ [wait_signal("go")]

      if length(got) < 3 do
        continue_as_new(%{"id" => input["id"], "got" => got}, rollover_signals: true)
      else
        %{"got" => got}
      end
    end
  end

  setup %{engine_name: instance} do
    {:ok, instance: instance}
  end

  defp start!(module, id, ctx) do
    {:ok, execution} = Endurant.insert(module, %{"id" => id}, instance: ctx.instance)
    execution.id
  end

  defp finished!(id, ctx) do
    {:ok, execution} = PostgresHelper.wait_for_execution!(id, 8_000, ctx.runtime_opts)
    assert execution.status == :completed
    execution.result |> Jason.encode!() |> Jason.decode!() |> Map.fetch!("got")
  end

  defp received(id, ctx) do
    id
    |> Endurant.events(instance: ctx.instance)
    |> Enum.filter(&(&1.type == :signal_received))
  end

  defp current_id(unique_id, ctx) do
    %{rows: [[id]]} =
      Repo.query!(
        "SELECT id FROM #{ctx.prefix}.endurant_executions WHERE unique_id = $1 " <>
          "ORDER BY inserted_at DESC LIMIT 1",
        [unique_id]
      )

    Ecto.UUID.load!(id)
  end

  defp eventually(fun, tries \\ 200) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("condition not met in time")
      true -> Process.sleep(20) && eventually(fun, tries - 1)
    end
  end

  test "a repeated id is delivered once, also after the workflow finished", ctx do
    id = start!(TwoSignals, "once", ctx)
    send_go = fn n, sid -> Endurant.signal(id, "go", %{"n" => n}, opts(ctx, sid)) end

    assert :ok = send_go.(1, "a")
    assert :ok = send_go.(99, "a")
    assert [%{payload: %{"signal_id" => "a"}}] = received(id, ctx)

    assert :ok = send_go.(2, "b")
    assert [%{"n" => 1}, %{"n" => 2}] = finished!(id, ctx)

    assert :ok = send_go.(1, "a")
    assert :ok = Endurant.signal("signal-id:once", "go", %{}, opts(ctx, "b"))
    assert {:error, :not_active} = send_go.(3, "c")
    assert length(received(id, ctx)) == 2
  end

  test "signals without an id, and the same id under another name, all count", ctx do
    id = start!(TwoSignals, "distinct", ctx)

    assert :ok = Endurant.signal(id, "other", %{}, opts(ctx, "a"))
    assert :ok = Endurant.signal(id, "go", %{"n" => 1}, opts(ctx, "a"))
    assert :ok = Endurant.signal(id, "go", %{"n" => 1}, instance: ctx.instance)
    assert [%{"n" => 1}, %{"n" => 1}] = finished!(id, ctx)
  end

  test "the same id can be used for different executions", ctx do
    one = start!(TwoSignals, "one", ctx)
    two = start!(TwoSignals, "two", ctx)

    for id <- [one, two] do
      assert :ok = Endurant.signal(id, "go", %{}, opts(ctx, "a"))
      assert length(received(id, ctx)) == 1
    end
  end

  test "simultaneous senders with one id deliver one signal", ctx do
    id = start!(TwoSignals, "parallel", ctx)

    results =
      1..20
      |> Task.async_stream(
        fn _ -> Endurant.signal(id, "go", %{}, opts(ctx, "same")) end,
        max_concurrency: 8
      )
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.all?(results, &(&1 == :ok))
    assert length(received(id, ctx)) == 1
  end

  test "an id stays known across several continue_as_new", ctx do
    first = start!(Continuing, "chain", ctx)
    unique_id = "signal-id:chain"
    send_go = fn n, sid -> Endurant.signal(unique_id, "go", %{"n" => n}, opts(ctx, sid)) end

    assert :ok = send_go.(1, "a")
    eventually(fn -> current_id(unique_id, ctx) != first end)
    second = current_id(unique_id, ctx)
    assert :ok = send_go.(99, "a")

    assert :ok = send_go.(2, "b")
    eventually(fn -> current_id(unique_id, ctx) != second end)
    third = current_id(unique_id, ctx)
    assert :ok = send_go.(99, "a")
    assert :ok = send_go.(99, "b")
    assert :ok = Endurant.signal(first, "go", %{"n" => 99}, opts(ctx, "b"))

    assert :ok = send_go.(3, "c")
    assert [%{"n" => 1}, %{"n" => 2}, %{"n" => 3}] = finished!(third, ctx)
  end

  test "a repeat inside the caller's transaction does not break that transaction", ctx do
    id = start!(TwoSignals, "tx", ctx)
    assert :ok = Endurant.signal(id, "go", %{}, opts(ctx, "a"))

    assert {:ok, :committed} =
             Repo.transaction(fn ->
               assert :ok = Endurant.signal(id, "go", %{}, opts(ctx, "a"))
               :committed
             end)
  end

  test "a rejected signal does not use up its id", ctx do
    id = start!(TwoSignals, "rejected", ctx)
    eventually(fn -> Endurant.execution(id, instance: ctx.instance).status == :waiting end)
    set_status(id, "workflow_error", ctx)
    assert {:error, :not_active} = Endurant.signal(id, "go", %{}, opts(ctx, "a"))

    set_status(id, "waiting", ctx)
    assert :ok = Endurant.signal(id, "go", %{}, opts(ctx, "a"))
    assert length(received(id, ctx)) == 1
  end

  test "ids are removed together with the execution", ctx do
    id = start!(TwoSignals, "pruned", ctx)
    for sid <- ["a", "b"], do: :ok = Endurant.signal(id, "go", %{}, opts(ctx, sid))
    finished!(id, ctx)

    count = fn ->
      Repo.query!("SELECT 1 FROM #{ctx.prefix}.endurant_signal_ids").num_rows
    end

    assert count.() == 2

    Repo.query!("DELETE FROM #{ctx.prefix}.endurant_executions WHERE id = $1", [
      Ecto.UUID.dump!(id)
    ])

    assert count.() == 0
  end

  test "a signal by unique_id reaches the successor when sent during continue_as_new", ctx do
    old = start!(TwoSignals, "handover", ctx)
    eventually(fn -> Endurant.execution(old, instance: ctx.instance).status == :waiting end)
    new = Ecto.UUID.generate()
    test_pid = self()
    table = "#{ctx.prefix}.endurant_executions"

    handover =
      Task.async(fn ->
        Repo.transaction(fn ->
          Repo.query!(
            "UPDATE #{table} SET status = 'continued_as_new', completed_at = now() WHERE id = $1",
            [Ecto.UUID.dump!(old)]
          )

          Repo.query!(
            "INSERT INTO #{table} (id, unique_id, queue, workflow_name, input, status) " <>
              "SELECT $2, unique_id, 'unused', workflow_name, input, 'pending' " <>
              "FROM #{table} WHERE id = $1",
            [Ecto.UUID.dump!(old), Ecto.UUID.dump!(new)]
          )

          send(test_pid, :handover_started)
          Process.sleep(300)
        end)
      end)

    assert_receive :handover_started, 2_000
    assert :ok = Endurant.signal("signal-id:handover", "go", %{}, instance: ctx.instance)
    Task.await(handover)
    assert length(received(new, ctx)) == 1
  end

  test "invalid ids and unknown options are refused", ctx do
    id = Ecto.UUID.generate()

    for bad <- ["", nil, 1, String.duplicate("x", 256)] do
      assert_raise ArgumentError, ~r/:signal_id/, fn ->
        Endurant.signal(id, "go", %{}, opts(ctx, bad))
      end
    end

    assert_raise ArgumentError, ~r/unknown keys/, fn ->
      Endurant.signal(id, "go", %{}, instance: ctx.instance, signalid: "a")
    end
  end

  defp opts(ctx, signal_id), do: [instance: ctx.instance, signal_id: signal_id]

  defp set_status(id, status, ctx) do
    Repo.query!(
      "UPDATE #{ctx.prefix}.endurant_executions " <>
        "SET status = '#{status}'::#{ctx.prefix}.endurant_execution_status WHERE id = $1",
      [Ecto.UUID.dump!(id)]
    )
  end
end
