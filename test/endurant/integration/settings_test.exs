defmodule Endurant.Integration.SettingsTest do
  use Endurant.TestSupport.IntegrationCase, async: false

  alias Endurant.Scheduler
  alias Endurant.Settings

  defmodule NoopArchiver do
    @behaviour Endurant.Archiver

    @impl true
    def init(_version, _opts), do: :ok

    @impl true
    def archive(_batch, _version, _opts), do: :ok
  end

  test "put/get setting", %{runtime_opts: runtime_opts} do
    id = "settings:put_get:#{System.unique_integer([:positive, :monotonic])}"

    assert :ok = Settings.put(id, %{"enabled" => true, "value" => 10}, runtime_opts)
    assert %{"enabled" => true, "value" => 10} = Settings.get(id, runtime_opts)
  end

  test "lease can be claimed, blocked, released, and reclaimed", %{runtime_opts: runtime_opts} do
    id = "settings:lease:#{System.unique_integer([:positive, :monotonic])}"

    assert :ok = Settings.put_new(id, %{}, runtime_opts)
    assert {:ok, 1} = Settings.claim_lease(id, "owner-a", 500, runtime_opts)
    assert :busy = Settings.claim_lease(id, "owner-b", 500, runtime_opts)
    assert :ok = Settings.release_lease(id, "owner-a", runtime_opts)
    assert {:ok, 2} = Settings.claim_lease(id, "owner-b", 500, runtime_opts)
  end

  test "heartbeat reports lock_lost after lease expiry", %{runtime_opts: runtime_opts} do
    id = "settings:heartbeat:#{System.unique_integer([:positive, :monotonic])}"

    assert :ok = Settings.put_new(id, %{}, runtime_opts)
    assert {:ok, 1} = Settings.claim_lease(id, "owner-a", 30, runtime_opts)
    Process.sleep(80)
    assert {:error, :lock_lost} = Settings.heartbeat_lease(id, "owner-a", 30, runtime_opts)
  end

  test "a free lease is never busy, even if its row is deleted during the claim", %{
    runtime_opts: runtime_opts,
    prefix: prefix
  } do
    id = "settings:deleted:#{System.unique_integer([:positive, :monotonic])}"

    deleter =
      Task.async(fn ->
        for _ <- 1..400 do
          PostgresHelper.Repo.query!(
            "DELETE FROM #{prefix}.endurant_settings WHERE id = $1",
            [id],
            log: false
          )
        end
      end)

    results = for _ <- 1..400, do: Settings.claim_lease(id, "owner-a", 5_000, runtime_opts)
    Task.await(deleter)

    assert Enum.reject(results, &match?({:ok, _}, &1)) == []
  end

  test "claiming a lease keeps the other values in the row", %{runtime_opts: runtime_opts} do
    id = "settings:keep:#{System.unique_integer([:positive, :monotonic])}"

    assert :ok = Settings.put(id, %{"enabled" => true}, runtime_opts)
    assert {:ok, 1} = Settings.claim_lease(id, "owner-a", 5_000, runtime_opts)
    assert %{"enabled" => true, "owner" => "owner-a"} = Settings.get(id, runtime_opts)
  end

  test "scheduler acquires its lease row", %{runtime_opts: runtime_opts, engine_name: engine_name} do
    id = Scheduler.setting_id(engine_name)

    assert wait_until(fn ->
             case Settings.get(id, runtime_opts) do
               %{"owner" => owner, "lease_until_ms" => lease_until}
               when is_binary(owner) and is_integer(lease_until) ->
                 owner != ""

               _ ->
                 false
             end
           end)
  end

  test "a shutdown releases the lease", %{runtime_opts: runtime_opts, prefix: prefix} do
    archiver = "shutdown-release"
    archiver_setting = Endurant.Archivers.setting_id(archiver)
    assert :ok = Settings.put(archiver_setting, %{"enabled" => true}, runtime_opts)

    base = [instance: "shutdown-release", repo: PostgresHelper.Repo, prefix: prefix]

    workers = [
      {Scheduler, "settings:scheduler_shutdown", []},
      {Endurant.Pruner, "settings:pruner_shutdown", [retention_ms: 60_000]},
      {Endurant.ArchiveWorker, archiver_setting,
       [archiver: archiver, archiver_module: NoopArchiver, archiver_opts: []]}
    ]

    for {module, id, opts} <- workers do
      start_supervised!({module, base ++ [setting_id: id] ++ opts})
      assert wait_until(fn -> is_binary((Settings.get(id, runtime_opts) || %{})["owner"]) end)

      :ok = stop_supervised(module)
      assert %{"owner" => nil, "lease_until_ms" => 0} = Settings.get(id, runtime_opts)
    end
  end

  for {module, event} <- [
        {Endurant.Pruner, [:endurant, :pruner, :scan]},
        {Endurant.ArchiveWorker, [:endurant, :archiver, :scan]}
      ] do
    test "#{inspect(module)} keeps one scan timer after losing and regaining its lease", %{
      runtime_opts: runtime_opts,
      prefix: prefix
    } do
      archiver = "scan-timer"
      id = Endurant.Archivers.setting_id(archiver)
      # Telemetry metadata is lowercase.
      instance = String.downcase("scan-timer:#{inspect(unquote(module))}")
      assert :ok = Settings.put(id, %{"enabled" => true}, runtime_opts)

      test_pid = self()
      handler = {__MODULE__, instance}

      :telemetry.attach(
        handler,
        unquote(event),
        fn _event, _measurements, meta, _config ->
          if meta.instance == instance, do: send(test_pid, :scan)
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      start_supervised!(
        {unquote(module),
         instance: instance,
         repo: PostgresHelper.Repo,
         prefix: prefix,
         setting_id: id,
         archiver: archiver,
         archiver_module: NoopArchiver,
         retention_ms: 60_000,
         heartbeat_ms: 20,
         retry_ms: 10,
         scan_ms: 1_000}
      )

      # Each time it gets the lease it scans at once, so these scans all happen
      # while the timer of the first lease is still pending.
      assert_receive :scan, 2_000

      for _ <- 1..4 do
        assert :ok = Settings.merge(id, %{"lease_until_ms" => 0}, runtime_opts)
        assert_receive :scan, 900
      end

      # One loop scans once per second.
      assert_receive :scan, 2_000
      refute_receive :scan, 600
    end
  end

  defp wait_until(fun, timeout_ms \\ 2_000, poll_ms \\ 25) when is_function(fun, 0) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until(fun, deadline, poll_ms)
  end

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
