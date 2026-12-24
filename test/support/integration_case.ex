defmodule Endurant.TestSupport.IntegrationCase do
  @moduledoc false

  use ExUnit.CaseTemplate

  alias Endurant.TestSupport.PostgresHelper

  using do
    quote do
      use ExUnit.Case, async: false

      alias Endurant.TestSupport.PostgresHelper
      alias Endurant.TestSupport.WorkflowHelpers
    end
  end

  setup_all context do
    prefix = "workflow_dx"
    engine_name = "#{inspect(context.module)}.engine"

    :ok = PostgresHelper.start_repo!()
    {:ok, _pid} = start_supervised(PostgresHelper.Repo)
    :ok = PostgresHelper.prepare_prefix!(prefix)
    Application.put_env(:endurant, :repo, PostgresHelper.Repo)

    {:ok, _pid} =
      start_supervised(
        {Endurant.Supervisor,
         name: engine_name,
         repo: PostgresHelper.Repo,
         prefix: prefix,
         queues: [
           orders: [concurrency: 1, cached_limit: 1, poll_interval: 25]
         ]}
      )

    on_exit(fn ->
      pid = Endurant.Supervisor.supervisor_pid(engine_name)

      # Wait until the engine is really gone. All modules use the same schema
      # name, so an engine that is still running could touch the next module's.
      if is_pid(pid) do
        ref = Process.monitor(pid)
        Process.exit(pid, :shutdown)

        receive do
          {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
        after
          5_000 ->
            Process.exit(pid, :kill)

            receive do
              {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
            after
              1_000 -> :ok
            end
        end
      end

      :ok = PostgresHelper.cleanup_prefix!(prefix)
    end)

    {:ok,
     prefix: prefix,
     runtime_opts: PostgresHelper.runtime_opts(prefix, engine_name),
     engine_name: engine_name}
  end

  setup %{prefix: prefix} do
    :ok = PostgresHelper.truncate_prefix!(prefix)
    :ok
  end
end
