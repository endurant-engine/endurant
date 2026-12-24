defmodule Endurant.Integration.ScheduledTest do
  use Endurant.TestSupport.IntegrationCase

  alias Endurant.Schedules

  defmodule FastScheduleWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn %{"id" => id} -> "scheduled:#{id}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      %{id: input["id"], kind: "fast"}
    end
  end

  defmodule BlockingScheduleWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      queue("orders")
      unique_id(fn %{"id" => id} -> "scheduled:#{id}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      wait_signal("release_#{input["id"]}")
      %{id: input["id"], kind: "blocking"}
    end
  end

  defmodule QueueRequiredScheduleWorkflow do
    use Endurant.Workflow, version: "1"

    workflow do
      unique_id(fn %{"id" => id} -> "scheduled-no-queue:#{id}" end)
    end

    @impl Endurant.Workflow
    def run(_version, input) do
      %{id: input["id"], kind: "no-queue"}
    end
  end

  test "scheduled row dispatches to execution", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    scheduled_at = DateTime.add(DateTime.utc_now(), 100, :millisecond)

    assert {:ok, scheduled} =
             Endurant.schedule(
               FastScheduleWorkflow,
               %{"id" => "dispatch"},
               scheduled_at,
               instance: engine_name
             )

    assert wait_until(fn ->
             case Schedules.get(scheduled.id, runtime_opts) do
               %{status: :dispatched, dispatched_execution_id: execution_id}
               when is_binary(execution_id) ->
                 true

               _ ->
                 false
             end
           end)

    %{dispatched_execution_id: execution_id} = Schedules.get(scheduled.id, runtime_opts)

    assert {:ok, %{status: :completed, result: %{id: id, kind: kind}}} =
             PostgresHelper.wait_for_execution!(execution_id, 5_000, runtime_opts)

    assert id in ["dispatch", :dispatch]
    assert kind in ["fast", :fast]
  end

  test "schedules and crons run the version deployed when they are due", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    deploy_versioned_workflow("1")
    module = Endurant.Integration.ScheduledTest.VersionedWorkflow
    due = DateTime.add(DateTime.utc_now(), 60, :second)

    {:ok, scheduled} = Endurant.schedule(module, %{"id" => "one"}, due, instance: engine_name)
    {:ok, cron} = Endurant.cron(module, %{"id" => "cron"}, "* * * * *", instance: engine_name)
    assert %{version: "1"} = Schedules.get(scheduled.id, runtime_opts)

    deploy_versioned_workflow("2")
    prefix = Keyword.fetch!(runtime_opts, :prefix)

    for {table, column} <- [
          {"endurant_scheduled_executions", "scheduled_at"},
          {"endurant_cron_schedules", "next_run_at"}
        ] do
      PostgresHelper.Repo.query!(
        "UPDATE #{prefix}.#{table} SET #{column} = timezone('UTC', now()) - interval '1 second'"
      )
    end

    cron_fire = fn ->
      Enum.find(
        Endurant.scheduled(cron_schedule_id: cron.id, instance: engine_name),
        &(&1.status == :dispatched)
      )
    end

    assert wait_until(fn ->
             cron_fire.() != nil and
               Schedules.get(scheduled.id, runtime_opts).status == :dispatched
           end)

    for row <- [Schedules.get(scheduled.id, runtime_opts), cron_fire.()] do
      assert row.version == "2"

      assert {:ok, %{status: :completed, result: %{ran: "2"}}} =
               PostgresHelper.wait_for_execution!(
                 row.dispatched_execution_id,
                 5_000,
                 runtime_opts
               )
    end
  end

  defp deploy_versioned_workflow(version) do
    module = Endurant.Integration.ScheduledTest.VersionedWorkflow
    :code.purge(module)
    :code.delete(module)

    Code.compile_quoted(
      quote do
        defmodule unquote(module) do
          use Endurant.Workflow, version: unquote(version)

          workflow do
            queue("orders")
            unique_id(fn %{"id" => id} -> "versioned:#{id}" end)
          end

          @impl Endurant.Workflow
          def run(version, _input), do: %{ran: version}
        end
      end
    )
  end

  test "skip policy marks scheduled row skipped when same unique_id is already open", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    assert {:ok, running} =
             Endurant.insert(BlockingScheduleWorkflow, %{"id" => "skip"}, instance: engine_name)

    assert wait_for_execution_status(engine_name, running.id, [:running, :waiting])

    assert {:ok, scheduled} =
             Endurant.schedule(
               FastScheduleWorkflow,
               %{"id" => "skip"},
               DateTime.utc_now(),
               instance: engine_name
             )

    assert wait_until(fn ->
             case Schedules.get(scheduled.id, runtime_opts) do
               %{status: :skipped} -> true
               _ -> false
             end
           end)
  end

  test "public API lists and cancels scheduled rows", %{
    engine_name: engine_name,
    runtime_opts: runtime_opts
  } do
    scheduled_at = DateTime.add(DateTime.utc_now(), 60, :second)

    assert {:ok, scheduled} =
             Endurant.schedule(
               FastScheduleWorkflow,
               %{"id" => "cancel-scheduled"},
               scheduled_at,
               instance: engine_name
             )

    listed = Endurant.scheduled(status: :pending, instance: engine_name)
    assert Enum.any?(listed, &(&1.id == scheduled.id))

    assert :ok = Endurant.cancel_scheduled(scheduled.id, instance: engine_name)

    assert wait_until(fn ->
             case Schedules.get(scheduled.id, runtime_opts) do
               %{status: :cancelled} -> true
               _ -> false
             end
           end)
  end

  test "schedule requires workflows to declare a queue", %{engine_name: engine_name} do
    assert_raise ArgumentError, ~r/workflow must define queue/, fn ->
      Endurant.schedule(
        QueueRequiredScheduleWorkflow,
        %{"id" => "missing-queue"},
        DateTime.utc_now(),
        instance: engine_name
      )
    end
  end

  test "zoned schedules store their UTC instant", %{engine_name: instance, runtime_opts: opts} do
    utc = ~U[2100-01-02 12:00:00Z]
    zoned = %{utc | hour: 14, utc_offset: 7200, time_zone: "Etc/GMT-2", zone_abbr: "+02"}

    assert {:ok, schedule} =
             Endurant.schedule(FastScheduleWorkflow, %{"id" => "zone"}, zoned, instance: instance)

    assert DateTime.compare(Schedules.get(schedule.id, opts).scheduled_at, utc) == :eq
  end

  defmodule DisconnectedRepo do
    def query!(_, _, _), do: raise(DBConnection.ConnectionError, "disconnected")
  end

  test "cancelling propagates a connection failure" do
    assert_raise DBConnection.ConnectionError, fn ->
      Schedules.cancel(Ecto.UUID.generate(), repo: DisconnectedRepo)
    end
  end

  test "dispatch skips a due fire while cancellation holds its row lock", %{
    runtime_opts: opts,
    engine_name: instance
  } do
    sup = Endurant.Supervisor.supervisor_pid(instance)
    {:scheduler, scheduler, _, _} = List.keyfind(Supervisor.which_children(sup), :scheduler, 0)
    :sys.suspend(scheduler)

    try do
      {:ok, schedule} =
        Schedules.insert(FastScheduleWorkflow, %{"id" => "locked"}, DateTime.utc_now(), opts)

      assert {:ok, :ok} =
               PostgresHelper.Repo.transaction(fn ->
                 :ok = Schedules.cancel(schedule.id, opts)
                 assert 0 == Task.async(fn -> Schedules.dispatch_due(1, opts) end) |> Task.await()
                 :ok
               end)

      assert %{status: :cancelled, dispatched_execution_id: nil} =
               Schedules.get(schedule.id, opts)
    after
      :sys.resume(scheduler)
    end
  end

  test "a failed schedule status update rolls back the execution", %{runtime_opts: opts} do
    repo = PostgresHelper.Repo
    pending = "#{opts[:prefix]}.endurant_scheduled_executions"

    {:ok, schedule} =
      Schedules.insert(
        FastScheduleWorkflow,
        %{"id" => "rollback"},
        ~U[2100-01-01 00:00:00Z],
        opts
      )

    assert_raise MatchError, fn ->
      repo.transaction(fn ->
        repo.query!("UPDATE #{pending} SET scheduled_at = now() WHERE id = $1", [
          Ecto.UUID.dump!(schedule.id)
        ])

        repo.query!(
          "CREATE FUNCTION pg_temp.suppress_dispatch() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'"
        )

        repo.query!(
          "CREATE TRIGGER suppress_dispatch BEFORE UPDATE ON #{pending} FOR EACH ROW EXECUTE FUNCTION pg_temp.suppress_dispatch()"
        )

        Schedules.dispatch_due(1, opts)
      end)
    end

    assert %{status: :pending, dispatched_execution_id: nil} = Schedules.get(schedule.id, opts)

    assert %{rows: [[0]]} =
             repo.query!(
               "SELECT count(*) FROM #{opts[:prefix]}.endurant_executions WHERE unique_id = $1",
               [schedule.unique_id]
             )
  end

  test "a queued dispatch loses authority on expiry or a mismatched fence or owner", %{
    runtime_opts: opts
  } do
    state = %Endurant.Scheduler{
      setting_id: "stale",
      owner: "worker",
      fence: 1,
      active?: true,
      runtime_opts: opts,
      dispatch_limit: 1,
      dispatch_ms: 10_000
    }

    future = System.system_time(:millisecond) + 60_000

    for {owner, fence, until_ms} <- [
          {"worker", 1, 0},
          {"worker", 2, future},
          {"other", 1, future}
        ] do
      :ok =
        Endurant.Settings.put(
          "stale",
          %{owner: owner, fence: fence, lease_until_ms: until_ms},
          opts
        )

      assert {:noreply, %{active?: false, fence: nil}} =
               Endurant.Scheduler.handle_info({:dispatch, 1}, state)
    end
  end

  test "a dispatch timer from an earlier lease is dropped" do
    state = %Endurant.Scheduler{fence: 2, active?: true}

    assert {:noreply, ^state} = Endurant.Scheduler.handle_info({:dispatch, 1}, state)
    refute_receive _, 20
  end

  @spec wait_for_execution_status(
          Endurant.Config.instance_name(),
          binary(),
          [atom()],
          non_neg_integer()
        ) ::
          boolean()
  defp wait_for_execution_status(instance, execution_id, statuses, timeout_ms \\ 2_000) do
    wait_until(
      fn ->
        case Endurant.execution(execution_id, instance: instance) do
          %{status: status} -> status in statuses
          _ -> false
        end
      end,
      timeout_ms
    )
  end

  @spec wait_until((-> boolean()), non_neg_integer(), non_neg_integer()) :: boolean()
  defp wait_until(fun, timeout_ms \\ 2_000, poll_ms \\ 25) when is_function(fun, 0) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(fun, deadline, poll_ms)
  end

  @spec do_wait_until((-> boolean()), integer(), non_neg_integer()) :: boolean()
  defp do_wait_until(fun, deadline, poll_ms) do
    if fun.() do
      true
    else
      if System.monotonic_time(:millisecond) >= deadline do
        false
      else
        Process.sleep(poll_ms)
        do_wait_until(fun, deadline, poll_ms)
      end
    end
  end
end
