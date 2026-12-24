defmodule Endurant.Workflow.Tasks do
  @moduledoc false

  alias Endurant.Events
  alias Endurant.Serialization
  alias Endurant.Telemetry
  alias Endurant.Workflow
  alias Endurant.Workflow.AsyncHandle
  alias Endurant.Workflow.Replay
  alias Endurant.Workflow.TaskOptions

  @async_handles_key :endurant_workflow_async_handles
  @async_outcomes_key :endurant_workflow_async_outcomes
  # Internal task option carrying the step fields recorded in `task_started`.
  @step_opt :__endurant_step__

  # Sync
  @doc """
  Returns whether a task result came from workflow history or was executed in the
  current run.

  This is intended to be called with the same task name used in `task/3,4` or an
  async handle returned by `task_async/3,4`.

  ## Examples

      user = task(input, "fetch_user", fn i -> Accounts.get_user!(i["user_id"]) end)

      case task_source("fetch_user") do
        :executed -> Logger.info("fresh fetch")
        :history -> Logger.info("replayed fetch")
      end
  """
  @spec task_source(String.t() | AsyncHandle.t()) :: :executed | :history
  def task_source(name_or_handle) do
    runtime = Workflow.runtime!()

    task_key =
      case name_or_handle do
        %AsyncHandle{task_key: task_key} -> task_key
        other -> normalize_task_name!(other)
      end

    case Map.fetch(Map.get(runtime, :task_sources, %{}), task_key) do
      {:ok, source} when source in [:executed, :history] ->
        source

      _ ->
        raise ArgumentError,
              "task source is unavailable for #{inspect(task_key)}; call task_source/1 after the task has been resolved"
    end
  end

  @doc """
  Runs a deterministic task and returns its result.

  If a result for `name` already exists in workflow runtime state, it is returned without
  re-running `fun`.

  ## Options

    * `:timeout_ms` - how long one attempt may run (default `:infinity`). An
      attempt that takes longer is killed and fails with
      `Endurant.TaskTimeoutError`. With a timeout the task runs in its own
      process and cannot call other tasks, sleeps, signals or child workflows.
    * `:retry` - keyword options:
      * `:max_attempts` (default `3`)
      * `:backoff` (`:constant` or `:exponential`, default `:exponential`)
      * `:base_ms` (default `250`)
      * `:max_ms` (default `30_000`)
      * `:non_retryable` - exception modules that fail the task at once
        (default `[]`; `Endurant.NonRetryableError` always does)

  ## Example

      user = task(input, "fetch_user", fn i -> Accounts.get_user!(i.user_id) end)
  """
  @spec task(term(), String.t(), (term() -> term())) :: term()
  @spec task(term(), String.t(), (term() -> term()), keyword()) :: term()
  def task(input, name, fun, opts \\ []) when is_function(fun, 1) and is_list(opts) do
    :ok = TaskOptions.validate!(opts)
    task_key = normalize_task_name!(name)
    step_fields = Replay.next_step!("task", task_key, input: input)
    do_task(name, fn -> fun.(input) end, Keyword.put(opts, @step_opt, step_fields))
  end

  @spec do_task(String.t(), (-> term()), keyword()) :: term()
  defp do_task(name, fun, opts) when is_function(fun, 0) and is_list(opts) do
    runtime = Workflow.runtime!()
    task_key = normalize_task_name!(name)
    attempts = task_attempts(runtime, task_key)
    max_attempts = TaskOptions.max_attempts(opts)

    case recorded_outcome(runtime, task_key) do
      {:ok, result} ->
        result

      {:failed, error} ->
        raise_task_failure(error)

      :none ->
        if attempts >= max_attempts do
          raise RuntimeError,
                "task #{inspect(task_key)} exceeded max attempts (#{attempts}/#{max_attempts})"
        end

        # After a restart, wait for what is left of the backoff.
        case remaining_backoff_ms(runtime, task_key, attempts, opts) do
          0 -> :ok
          delay -> Workflow.retry_sleep(retry_wait_key(task_key, attempts), delay)
        end

        task_run_id = new_task_run_id()
        started_at = Telemetry.monotonic_time()

        step_fields = Keyword.get(opts, @step_opt, %{})

        :ok =
          append_task_event(
            runtime,
            :task_started,
            Map.merge(task_event_payload(task_key, task_run_id), step_fields)
          )

        Replay.written(step_fields)
        emit_task(runtime, :started, %{count: 1})

        try do
          # Hand back the value as replay will see it (read from JSON storage),
          # so the first run and every replay take the same branches.
          result =
            Serialization.json_roundtrip!(
              run_body(step_fields, task_key, fun, opts),
              "result of task #{inspect(task_key)}"
            )

          :ok =
            append_task_event(
              runtime,
              :task_completed,
              task_event_payload(task_key, task_run_id, %{result: result})
            )

          current_runtime = Workflow.runtime!()

          Workflow.put_runtime(%{
            current_runtime
            | task_results: Map.put(current_runtime.task_results, task_key, result),
              task_sources:
                Map.put(Map.get(current_runtime, :task_sources, %{}), task_key, :executed)
          })

          emit_task(runtime, :completed, %{
            count: 1,
            duration_ms: Telemetry.duration_ms(started_at)
          })

          result
        rescue
          error in [
            Endurant.DuplicateStepError,
            Endurant.NondeterminismError,
            Endurant.TaskOptionError
          ] ->
            # A nested step is wrong in the workflow code. The task itself did
            # not fail, so this must not use up its attempts.
            reraise error, __STACKTRACE__

          error ->
            handle_failure(
              {name, task_key, task_run_id, started_at, fun, opts},
              :error,
              error,
              __STACKTRACE__
            )
        catch
          :throw, {:endurant_halt, :waiting_persisted} = signal ->
            throw(signal)

          :throw, {:endurant_halt, :not_running} ->
            throw({:endurant_halt, :not_running})

          :throw, {:endurant_wait, _wait_spec} = signal ->
            throw(signal)

          :throw, {:endurant_continue_as_new, _continue_as_new} = signal ->
            throw(signal)

          kind, reason ->
            handle_failure(
              {name, task_key, task_run_id, started_at, fun, opts},
              kind,
              reason,
              __STACKTRACE__
            )
        end
    end
  end

  # Records the failed attempt, then retries after the backoff or raises.
  @spec handle_failure(tuple(), atom(), term(), list()) :: term() | no_return()
  defp handle_failure(attempt_context, kind, reason, stacktrace) do
    {name, task_key, task_run_id, started_at, fun, opts} = attempt_context
    runtime = Workflow.runtime!()
    attempt = task_attempts(runtime, task_key) + 1
    error = failure_payload(kind, reason)
    {next, failure_fields} = plan_failure(attempt, opts, kind, reason)

    :ok =
      append_task_event(
        runtime,
        :task_failed,
        task_event_payload(task_key, task_run_id, Map.put(failure_fields, :error, error))
      )

    runtime = %{
      runtime
      | task_failures: Map.put(runtime.task_failures || %{}, task_key, attempt)
    }

    Workflow.put_runtime(
      if next == :final,
        do: put_final(runtime, task_key, with_exception(error, reason)),
        else: runtime
    )

    emit_task(
      runtime,
      :failed,
      %{count: 1, duration_ms: Telemetry.duration_ms(started_at), attempt: attempt},
      %{error_kind: Telemetry.error_kind(error)}
    )

    case next do
      :final ->
        :erlang.raise(kind, reason, stacktrace)

      {:retry, delay} ->
        emit_task(runtime, :retry, %{count: 1, delay_ms: delay, attempt: attempt})
        Workflow.retry_sleep(retry_wait_key(task_key, attempt), delay)
        do_task(name, fun, opts)
    end
  end

  @spec append_task_event(map(), atom(), map()) :: :ok | no_return()
  defp append_task_event(runtime, type, payload) do
    case Events.append_if_running_owned(
           runtime.execution_id,
           runtime.worker_id,
           type,
           payload,
           runtime.opts
         ) do
      :ok ->
        :ok

      {:error, :not_running} ->
        throw({:endurant_halt, :not_running})
    end
  end

  # What happens after a failed attempt, and the fields that record it in
  # `task_failed`, so a replay waits as long or raises the same error.
  @spec plan_failure(pos_integer(), keyword(), atom(), term()) ::
          {:final | {:retry, pos_integer()}, map()}
  defp plan_failure(attempt, opts, kind, reason) do
    if TaskOptions.retry?(attempt, opts, kind, reason) do
      delay = TaskOptions.retry_delay_ms(attempt, opts)
      retry_at = DateTime.add(DateTime.utc_now(), delay, :millisecond)
      {{:retry, delay}, %{retry_at: DateTime.to_iso8601(retry_at)}}
    else
      {:final, %{final: true}}
    end
  end

  # Never longer than the configured backoff, so a clock that differs between
  # nodes cannot delay a retry indefinitely.
  @spec remaining_backoff_ms(map(), String.t(), non_neg_integer(), keyword()) ::
          non_neg_integer()
  defp remaining_backoff_ms(runtime, task_key, attempts, opts) do
    with retry_at when is_binary(retry_at) <-
           runtime |> Map.get(:task_retry_at, %{}) |> Map.get(task_key),
         {:ok, retry_at, _offset} <- DateTime.from_iso8601(retry_at) do
      retry_at
      |> DateTime.diff(DateTime.utc_now(), :millisecond)
      |> max(0)
      |> min(TaskOptions.retry_delay_ms(attempts, opts))
    else
      _ -> 0
    end
  end

  @spec retry_wait_key(String.t(), pos_integer()) :: String.t()
  defp retry_wait_key(task_key, attempt), do: "#{task_key}:#{attempt}"

  @spec task_attempts(map(), String.t()) :: non_neg_integer()
  defp task_attempts(runtime, task_key), do: Map.get(runtime.task_failures || %{}, task_key, 0)

  @spec recorded_outcome(map(), String.t()) :: {:ok, term()} | {:failed, map()} | :none
  defp recorded_outcome(runtime, task_key) do
    with :error <- Map.fetch(runtime.task_results, task_key),
         :error <- runtime |> Map.get(:task_final_errors, %{}) |> Map.fetch(task_key) do
      :none
    else
      {:ok, value} ->
        if Map.has_key?(runtime.task_results, task_key), do: {:ok, value}, else: {:failed, value}
    end
  end

  @spec put_final(map(), String.t(), map()) :: map()
  defp put_final(runtime, task_key, error) do
    finals = Map.get(runtime, :task_final_errors, %{})
    Map.put(runtime, :task_final_errors, Map.put(finals, task_key, error))
  end

  # Async
  @doc """
  Starts an asynchronous task and returns a handle.

  Use this to run work in parallel with other tasks. The returned handle is later resolved
  with `task_await/1` or `task_await_many/1`.

  ## Options

    * `:timeout_ms` and `:retry` - as in `task/4`

  ## Example

      user_h =
        task_async(input, "fetch_user", fn i ->
          Accounts.get_user!(i.user_id)
        end)

      cart_h =
        task_async(input, "fetch_cart", fn i ->
          Carts.get_cart!(i.cart_id)
        end)

      results = task_await_many([user_h, cart_h])
      user = results["fetch_user"]
      cart = results["fetch_cart"]
  """

  @spec task_async(term(), String.t(), (term() -> term())) :: Workflow.async_handle()
  @spec task_async(term(), String.t(), (term() -> term()), keyword()) :: Workflow.async_handle()
  def task_async(input, name, fun, opts \\ []) when is_function(fun, 1) and is_list(opts) do
    :ok = TaskOptions.validate!(opts)
    task_key = normalize_task_name!(name)
    step_fields = Replay.next_step!("task", task_key, input: input)
    start_async(input, name, fun, Keyword.put(opts, @step_opt, step_fields))
  end

  @spec start_async(term(), String.t(), (term() -> term()), keyword()) ::
          Workflow.async_handle()
  defp start_async(input, name, fun, opts) do
    drain_async_messages()
    runtime = Workflow.runtime!()
    task_key = normalize_task_name!(name)
    handles = async_handles()

    case recorded_outcome(runtime, task_key) do
      {outcome, value} ->
        if outcome == :failed do
          put_async_outcomes(Map.put(async_outcomes(), task_key, {:failed, value}))
        end

        %AsyncHandle{
          name: name,
          task_key: task_key,
          fun: fun,
          input: input,
          opts: opts,
          task: nil
        }

      :none ->
        case Map.get(handles, task_key) do
          %AsyncHandle{} = handle ->
            handle

          nil ->
            parent = self()
            initial_attempts = task_attempts(runtime, task_key)
            backoff_ms = remaining_backoff_ms(runtime, task_key, initial_attempts, opts)
            telemetry_metadata = task_telemetry_metadata(runtime)

            task =
              Task.async(fn ->
                # After a restart, wait for what is left of the backoff.
                Process.sleep(backoff_ms)

                run_async_task(
                  parent,
                  runtime.execution_id,
                  runtime.worker_id,
                  task_key,
                  input,
                  fun,
                  opts,
                  initial_attempts,
                  runtime.opts,
                  telemetry_metadata
                )
              end)

            Process.unlink(task.pid)
            # The worker writes `task_started` (with the step fields) itself.
            Replay.written(Keyword.get(opts, @step_opt))

            handle = %AsyncHandle{
              name: name,
              task_key: task_key,
              fun: fun,
              input: input,
              opts: opts,
              task: task
            }

            put_async_outcomes(Map.delete(async_outcomes(), task_key))
            put_async_handles(Map.put(handles, task_key, handle))
            handle
        end
    end
  end

  @doc """
  Waits for one async handle and returns its result.

  Use this after `task_async/4` when you only need one result.

  ## Example

      user = task_await(user_h)
  """
  @spec task_await(Workflow.async_handle()) :: term()
  def task_await(%AsyncHandle{} = handle) do
    drain_async_messages()
    runtime = Workflow.runtime!()

    case Map.fetch(runtime.task_results, handle.task_key) do
      {:ok, result} ->
        cleanup_handle(handle.task_key)
        result

      :error ->
        await_async_task_completion(handle)
        drain_async_messages()
        resolve_async_outcome!(handle.task_key)
    end
  end

  @doc """
  Waits for multiple async handles and returns `%{task_key => result}`.

  Use this after starting multiple tasks with `task_async/4`.

  ## Example

      results = task_await_many([user_h, cart_h])
      user = results["fetch_user"]
      cart = results["fetch_cart"]
  """
  @spec task_await_many([Workflow.async_handle()]) :: %{String.t() => term()}
  def task_await_many(handles) when is_list(handles) do
    validate_unique_handle_keys!(handles)
    drain_async_messages()

    sorted = Enum.sort_by(handles, & &1.task_key)
    pending = Enum.map(sorted, & &1.task_key) |> MapSet.new()

    wait_for_async_keys(pending)
    drain_async_messages()

    Enum.reduce(sorted, %{}, fn handle, acc ->
      Map.put(acc, handle.task_key, resolve_async_outcome!(handle.task_key))
    end)
  end

  @doc false
  @spec delete_runtime_state() :: :ok
  def delete_runtime_state do
    Process.delete(@async_handles_key)
    Process.delete(@async_outcomes_key)
    :ok
  end

  @spec async_handles() :: %{String.t() => Workflow.async_handle()}
  defp async_handles do
    Process.get(@async_handles_key, %{})
  end

  @spec async_outcomes() :: %{String.t() => {:ok | :failed | :error | :control, term()}}
  defp async_outcomes do
    Process.get(@async_outcomes_key, %{})
  end

  @spec put_async_outcomes(%{String.t() => {:ok | :failed | :error | :control, term()}}) :: :ok
  defp put_async_outcomes(outcomes) when is_map(outcomes) do
    Process.put(@async_outcomes_key, outcomes)
    :ok
  end

  @spec put_async_handles(%{String.t() => Workflow.async_handle()}) :: :ok
  defp put_async_handles(handles) when is_map(handles) do
    Process.put(@async_handles_key, handles)
    :ok
  end

  @spec cleanup_handle(String.t()) :: :ok
  defp cleanup_handle(task_key) when is_binary(task_key) do
    handles = async_handles()

    case Map.pop(handles, task_key) do
      {%AsyncHandle{task: %Task{} = task}, rest} ->
        _ = Task.shutdown(task, :brutal_kill)
        put_async_handles(rest)

      {_existing, rest} ->
        put_async_handles(rest)
    end

    :ok
  end

  @spec await_async_task_completion(Workflow.async_handle()) :: :ok
  defp await_async_task_completion(%AsyncHandle{task: nil}), do: :ok

  defp await_async_task_completion(%AsyncHandle{} = handle) do
    wait_for_async_keys(MapSet.new([handle.task_key]))
  end

  # Only async-task messages are consumed here. Other messages (for example
  # heartbeat notifications for the executor) must stay in the mailbox.
  @spec drain_async_messages() :: :ok
  defp drain_async_messages do
    case receive_async_message(0) do
      :ok -> drain_async_messages()
      :timeout -> :ok
    end
  end

  @spec wait_for_async_keys(MapSet.t(String.t())) :: :ok
  defp wait_for_async_keys(pending) do
    pending =
      Enum.reject(pending, &async_resolved?/1)
      |> MapSet.new()

    if MapSet.size(pending) == 0 do
      :ok
    else
      :ok = receive_async_message(:infinity)
      wait_for_async_keys(pending)
    end
  end

  @spec receive_async_message(timeout()) :: :ok | :timeout
  defp receive_async_message(timeout) do
    refs = async_task_refs()

    receive do
      {:endurant_async_attempt_failed, _task_key} = message ->
        handle_async_message(message)

      {:endurant_async_done, _task_key, _outcome} = message ->
        handle_async_message(message)

      {:DOWN, ref, :process, _pid, reason} when is_map_key(refs, ref) ->
        handle_async_down(Map.fetch!(refs, ref), reason)

      {ref, _reply} when is_map_key(refs, ref) ->
        :ok
    after
      timeout -> :timeout
    end
  end

  @spec async_task_refs() :: %{reference() => String.t()}
  defp async_task_refs do
    Enum.reduce(async_handles(), %{}, fn
      {task_key, %AsyncHandle{task: %Task{ref: ref}}}, acc -> Map.put(acc, ref, task_key)
      _other, acc -> acc
    end)
  end

  # A worker that died without reporting (killed, linked crash, VM-level
  # exit) would otherwise leave its key unresolved forever. The outcome
  # message is always sent before the worker exits, so an unresolved key at
  # this point means no outcome is coming.
  @spec handle_async_down(String.t(), term()) :: :ok
  defp handle_async_down(task_key, reason) do
    if async_resolved?(task_key) do
      :ok
    else
      put_async_outcomes(
        Map.put(
          async_outcomes(),
          task_key,
          {:error, %{kind: :exit, reason: inspect(reason)}}
        )
      )
    end
  end

  @spec async_resolved?(String.t()) :: boolean()
  defp async_resolved?(task_key) do
    runtime = Workflow.runtime!()

    Map.has_key?(runtime.task_results, task_key) or
      Map.has_key?(async_outcomes(), task_key)
  end

  @spec handle_async_message(tuple()) :: :ok
  defp handle_async_message({:endurant_async_attempt_failed, task_key}) do
    runtime = Workflow.runtime!()
    task_failures = runtime.task_failures || %{}

    Workflow.put_runtime(%{
      runtime
      | task_failures: Map.update(task_failures, task_key, 1, &(&1 + 1))
    })

    :ok
  end

  defp handle_async_message({:endurant_async_done, task_key, {:ok, result}}) do
    runtime = Workflow.runtime!()

    Workflow.put_runtime(%{
      runtime
      | task_results: Map.put(runtime.task_results, task_key, result),
        task_sources: Map.put(Map.get(runtime, :task_sources, %{}), task_key, :executed)
    })

    put_async_outcomes(Map.put(async_outcomes(), task_key, {:ok, result}))
    :ok
  end

  defp handle_async_message({:endurant_async_done, task_key, {:failed, error}}) do
    Workflow.put_runtime(put_final(Workflow.runtime!(), task_key, error))
    put_async_outcomes(Map.put(async_outcomes(), task_key, {:failed, error}))
    :ok
  end

  defp handle_async_message({:endurant_async_done, task_key, {:error, reason}}) do
    put_async_outcomes(Map.put(async_outcomes(), task_key, {:error, reason}))
    :ok
  end

  defp handle_async_message({:endurant_async_done, task_key, {:control, signal}}) do
    put_async_outcomes(Map.put(async_outcomes(), task_key, {:control, signal}))
    :ok
  end

  defp handle_async_message(_message), do: :ok

  @spec resolve_async_outcome!(String.t()) :: term() | no_return()
  defp resolve_async_outcome!(task_key) do
    runtime = Workflow.runtime!()

    case Map.fetch(runtime.task_results, task_key) do
      {:ok, result} ->
        cleanup_handle(task_key)
        result

      :error ->
        case Map.get(async_outcomes(), task_key) do
          {:ok, result} ->
            cleanup_handle(task_key)
            result

          {:error, %{kind: :not_running}} ->
            cleanup_handle(task_key)
            throw({:endurant_halt, :not_running})

          {:control, signal} ->
            cleanup_handle(task_key)
            throw(signal)

          {:failed, error} ->
            cleanup_handle(task_key)
            raise_task_failure(error)

          {:error, reason} ->
            cleanup_handle(task_key)
            raise_async_reason(reason)

          nil ->
            raise RuntimeError, "missing async outcome for task #{inspect(task_key)}"
        end
    end
  end

  # Raises the final failure of a task again. Within the same run that is the
  # original exception. On replay it is rebuilt with the same module, so the
  # same `rescue` clause matches, but only its message was stored.
  @spec raise_task_failure(map()) :: no_return()
  defp raise_task_failure(%{exception: exception}), do: raise(exception)

  defp raise_task_failure(error) do
    module = error_field(error, :module)

    if is_binary(module) do
      raise rebuild_exception(module, error_field(error, :message))
    else
      raise RuntimeError,
            "task failed (#{error_field(error, :kind)}): #{error_field(error, :reason)}"
    end
  end

  @spec rebuild_exception(String.t(), String.t()) :: Exception.t()
  defp rebuild_exception(module_name, message) do
    module = Module.safe_concat([module_name])
    true = Code.ensure_loaded?(module) and function_exported?(module, :__struct__, 0)
    struct(module, message: message)
  rescue
    # The module no longer exists.
    _ in [ArgumentError, MatchError] -> RuntimeError.exception("#{module_name}: #{message}")
  end

  # The recorded error plus, for use within this run, the exception itself.
  @spec with_exception(map(), term()) :: map()
  defp with_exception(error, exception) when is_exception(exception),
    do: Map.put(error, :exception, exception)

  defp with_exception(error, _reason), do: error

  # Errors read from history have string keys.
  @spec error_field(map(), atom()) :: term()
  defp error_field(error, key), do: Map.get(error, key) || Map.get(error, Atom.to_string(key))

  @spec raise_async_reason(map()) :: no_return()
  defp raise_async_reason(%{kind: kind, reason: reason}) do
    raise RuntimeError, "async task failed (#{inspect(kind)}): #{inspect(reason)}"
  end

  defp raise_async_reason(other) do
    raise RuntimeError, "async task failed: #{inspect(other)}"
  end

  @spec run_async_task(
          pid(),
          binary(),
          String.t(),
          String.t(),
          term(),
          (term() -> term()),
          keyword(),
          non_neg_integer(),
          keyword(),
          map()
        ) :: :ok
  defp run_async_task(
         owner,
         execution_id,
         worker_id,
         task_key,
         input,
         fun,
         task_opts,
         attempts,
         runtime_opts,
         telemetry_metadata
       ) do
    max = TaskOptions.max_attempts(task_opts)

    if attempts >= max do
      send(owner, {:endurant_async_done, task_key, {:error, %{kind: :retry_exhausted}}})
      :ok
    else
      run_async_task_attempt(
        owner,
        execution_id,
        worker_id,
        task_key,
        input,
        fun,
        task_opts,
        attempts,
        runtime_opts,
        telemetry_metadata
      )
    end
  end

  @spec run_async_task_attempt(
          pid(),
          binary(),
          String.t(),
          String.t(),
          term(),
          (term() -> term()),
          keyword(),
          non_neg_integer(),
          keyword(),
          map()
        ) :: :ok
  defp run_async_task_attempt(
         owner,
         execution_id,
         worker_id,
         task_key,
         input,
         fun,
         task_opts,
         attempts,
         runtime_opts,
         telemetry_metadata
       ) do
    task_run_id = new_task_run_id()
    started_at = Telemetry.monotonic_time()

    case Events.append_if_running_owned(
           execution_id,
           worker_id,
           :task_started,
           Map.merge(
             task_event_payload(task_key, task_run_id),
             Keyword.get(task_opts, @step_opt, %{})
           ),
           runtime_opts
         ) do
      {:error, :not_running} ->
        send(owner, {:endurant_async_done, task_key, {:error, %{kind: :not_running}}})
        :ok

      :ok ->
        emit_task(telemetry_metadata, :started, %{count: 1})

        try do
          result =
            Serialization.json_roundtrip!(
              run_with_timeout(task_key, fn -> fun.(input) end, task_opts),
              "result of task #{inspect(task_key)}"
            )

          case Events.append_if_running_owned(
                 execution_id,
                 worker_id,
                 :task_completed,
                 task_event_payload(task_key, task_run_id, %{result: result}),
                 runtime_opts
               ) do
            :ok ->
              emit_task(telemetry_metadata, :completed, %{
                count: 1,
                duration_ms: Telemetry.duration_ms(started_at)
              })

              send(owner, {:endurant_async_done, task_key, {:ok, result}})
              :ok

            {:error, :not_running} ->
              send(owner, {:endurant_async_done, task_key, {:error, %{kind: :not_running}}})
              :ok
          end
        rescue
          error ->
            handle_async_failure(
              owner,
              execution_id,
              worker_id,
              task_key,
              input,
              fun,
              task_opts,
              attempts,
              runtime_opts,
              telemetry_metadata,
              {:error, error},
              task_run_id,
              started_at
            )
        catch
          :throw, {:endurant_halt, :waiting_persisted} = signal ->
            send(owner, {:endurant_async_done, task_key, {:control, signal}})
            :ok

          :throw, {:endurant_halt, :not_running} = signal ->
            send(owner, {:endurant_async_done, task_key, {:control, signal}})
            :ok

          :throw, {:endurant_wait, _wait_spec} = signal ->
            send(owner, {:endurant_async_done, task_key, {:control, signal}})
            :ok

          :throw, {:endurant_continue_as_new, _continue_as_new} = signal ->
            send(owner, {:endurant_async_done, task_key, {:control, signal}})
            :ok

          kind, reason ->
            handle_async_failure(
              owner,
              execution_id,
              worker_id,
              task_key,
              input,
              fun,
              task_opts,
              attempts,
              runtime_opts,
              telemetry_metadata,
              {kind, reason},
              task_run_id,
              started_at
            )
        end
    end
  end

  @spec handle_async_failure(
          pid(),
          binary(),
          String.t(),
          String.t(),
          term(),
          (term() -> term()),
          keyword(),
          non_neg_integer(),
          keyword(),
          map(),
          {atom(), term()},
          String.t(),
          integer()
        ) :: :ok
  defp handle_async_failure(
         owner,
         execution_id,
         worker_id,
         task_key,
         input,
         fun,
         task_opts,
         attempts,
         runtime_opts,
         telemetry_metadata,
         {kind, reason},
         task_run_id,
         started_at
       ) do
    next_attempt = attempts + 1
    error = failure_payload(kind, reason)
    {next, failure_fields} = plan_failure(next_attempt, task_opts, kind, reason)

    payload =
      task_event_payload(task_key, task_run_id, Map.put(failure_fields, :error, error))

    case Events.append_if_running_owned(
           execution_id,
           worker_id,
           :task_failed,
           payload,
           runtime_opts
         ) do
      {:error, :not_running} ->
        send(owner, {:endurant_async_done, task_key, {:error, %{kind: :not_running}}})
        :ok

      :ok ->
        send(owner, {:endurant_async_attempt_failed, task_key})

        emit_task(
          telemetry_metadata,
          :failed,
          %{
            count: 1,
            duration_ms: Telemetry.duration_ms(started_at),
            attempt: next_attempt
          },
          %{error_kind: Telemetry.error_kind(error)}
        )

        case next do
          :final ->
            send(
              owner,
              {:endurant_async_done, task_key, {:failed, with_exception(error, reason)}}
            )

            :ok

          {:retry, delay} ->
            emit_task(telemetry_metadata, :retry, %{
              count: 1,
              delay_ms: delay,
              attempt: next_attempt
            })

            Process.sleep(delay)

            run_async_task(
              owner,
              execution_id,
              worker_id,
              task_key,
              input,
              fun,
              task_opts,
              next_attempt,
              runtime_opts,
              telemetry_metadata
            )
        end
    end
  end

  @spec failure_payload(atom(), term()) :: map()
  defp failure_payload(:error, %_{} = error), do: format_error(error)
  defp failure_payload(kind, reason), do: %{kind: kind, reason: inspect(reason)}

  @spec task_event_payload(String.t(), String.t(), map()) :: map()
  defp task_event_payload(task_key, task_run_id, extra \\ %{}) do
    Map.merge(%{task: task_key, task_run_id: task_run_id}, extra)
  end

  @spec new_task_run_id() :: String.t()
  defp new_task_run_id, do: Ecto.UUID.generate()

  # Stream
  @doc """
  Returns a lazy stream of `{task_key, result}`.

  Use this to process many items with bounded parallelism.
  Consume with `Enum.to_list/1`, `Enum.reduce/3`, or similar.

  ## Options

    * `:max_concurrency` - how many tasks may run at once (default: scheduler count)
    * `:timeout_ms` and `:retry` - as in `task/4`, for each item

  ## Warning

  Workflows need to be Idempotence, the order of the Stream can change between runs.
  A changed order should not change the execution of the function.

  ## Example

      task_async_stream(items, fn item -> "item:\#{item.id}" end, fn item ->
        MyApp.process(item)
      end, max_concurrency: 8)
      |> Enum.to_list()
  """
  @spec task_async_stream(Enumerable.t(), (term() -> String.t()), (term() -> term())) ::
          Enumerable.t()
  @spec task_async_stream(Enumerable.t(), (term() -> String.t()), (term() -> term()), keyword()) ::
          Enumerable.t()
  def task_async_stream(items, key_fun, fun, opts \\ [])
      when is_function(key_fun, 1) and is_function(fun, 1) and is_list(opts) do
    :ok = TaskOptions.validate!(opts, [:max_concurrency])

    max_concurrency =
      positive_integer(Keyword.get(opts, :max_concurrency, System.schedulers_online()))

    task_opts = Keyword.drop(opts, [:max_concurrency])

    entries =
      items
      |> Enum.map(fn item -> {normalize_task_name!(key_fun.(item)), item} end)

    validate_unique_stream_keys!(entries)

    # Every item is a step, numbered in list order when the stream is created,
    # so the numbering does not depend on which items finish first.
    entries =
      Enum.map(entries, fn {key, item} ->
        {key, item, Replay.next_step!("task", key, input: item)}
      end)

    Stream.resource(
      fn ->
        %{
          remaining: entries,
          in_flight: %{},
          max_concurrency: max_concurrency,
          task_opts: task_opts,
          fun: fun
        }
      end,
      &task_async_stream_next/1,
      &task_async_stream_after/1
    )
  end

  @spec validate_unique_handle_keys!([Workflow.async_handle()]) :: :ok
  defp validate_unique_handle_keys!(handles) do
    handles
    |> Enum.map(& &1.task_key)
    |> validate_unique_keys!("task_await_many")
  end

  @spec validate_unique_stream_keys!([{String.t(), term()}]) :: :ok
  defp validate_unique_stream_keys!(entries) do
    entries
    |> Enum.map(fn {key, _item} -> normalize_task_name!(key) end)
    |> validate_unique_keys!("task_async_stream")
  end

  @spec validate_unique_keys!([String.t()], String.t()) :: :ok | no_return()
  defp validate_unique_keys!(keys, context) do
    duplicates =
      keys
      |> Enum.group_by(& &1)
      |> Enum.filter(fn {_key, values} -> length(values) > 1 end)
      |> Enum.map(&elem(&1, 0))

    case duplicates do
      [] ->
        :ok

      _ ->
        raise ArgumentError,
              "#{context} requires unique task keys, duplicates: #{inspect(duplicates)}"
    end
  end

  @spec task_async_stream_next(map()) :: {[{String.t(), term()}], map()} | {:halt, map()}
  defp task_async_stream_next(state) do
    %{
      remaining: remaining,
      in_flight: in_flight,
      max_concurrency: max,
      task_opts: task_opts,
      fun: fun
    } =
      state

    {remaining, in_flight} =
      fill_stream_slots(remaining, in_flight, max, task_opts, fun)

    if map_size(in_flight) == 0 do
      {:halt, %{state | remaining: remaining, in_flight: in_flight}}
    else
      case wait_for_any_async_key(Map.keys(in_flight)) do
        {:ok, task_key} ->
          result = resolve_async_outcome!(task_key)

          {[{task_key, result}],
           %{state | remaining: remaining, in_flight: Map.delete(in_flight, task_key)}}

        {:error, :empty} ->
          {:halt, %{state | remaining: remaining, in_flight: in_flight}}
      end
    end
  end

  @spec task_async_stream_after(map()) :: :ok
  defp task_async_stream_after(%{in_flight: in_flight}) do
    Enum.each(Map.keys(in_flight), &cleanup_handle/1)
    :ok
  end

  @spec fill_stream_slots(
          [{String.t(), term(), map()}],
          %{String.t() => Workflow.async_handle()},
          pos_integer(),
          keyword(),
          (term() -> term())
        ) :: {[{String.t(), term(), map()}], %{String.t() => Workflow.async_handle()}}
  defp fill_stream_slots(entries, in_flight, max_concurrency, task_opts, fun) do
    available = max(max_concurrency - map_size(in_flight), 0)
    {to_start, rest} = Enum.split(entries, available)

    in_flight =
      Enum.reduce(to_start, in_flight, fn {key, item, step_fields}, acc ->
        Map.put(
          acc,
          key,
          start_async(item, key, fun, Keyword.put(task_opts, @step_opt, step_fields))
        )
      end)

    {rest, in_flight}
  end

  @spec wait_for_any_async_key([String.t()]) :: {:ok, String.t()} | {:error, :empty}
  defp wait_for_any_async_key([]), do: {:error, :empty}

  defp wait_for_any_async_key(task_keys) do
    drain_async_messages()

    case Enum.find(task_keys, &async_resolved?/1) do
      nil ->
        :ok = receive_async_message(:infinity)
        wait_for_any_async_key(task_keys)

      key ->
        {:ok, key}
    end
  end

  # Shared helpers

  # Steps the task body takes are numbered below the task's own step.
  @spec run_body(map(), String.t(), (-> term()), keyword()) :: term()
  defp run_body(%{step: step_id}, task_key, fun, opts) do
    Replay.in_scope(step_id, fn -> run_with_timeout(task_key, fun, opts) end)
  end

  defp run_body(_step_fields, task_key, fun, opts), do: run_with_timeout(task_key, fun, opts)

  # A running function can only be stopped by killing its process, so a task
  # with a timeout gets a process of its own.
  @spec run_with_timeout(String.t(), (-> term()), keyword()) :: term()
  defp run_with_timeout(task_key, fun, opts) do
    case TaskOptions.timeout_ms(opts) do
      :infinity -> fun.()
      timeout_ms -> run_in_process(task_key, fun, timeout_ms)
    end
  end

  defp run_in_process(task_key, fun, timeout_ms) do
    owner = self()

    task =
      Task.async(fn ->
        kill_with_owner(owner)

        try do
          {:ok, fun.()}
        catch
          kind, reason -> {kind, reason, __STACKTRACE__}
        end
      end)

    # A killed body must fail the attempt, not take the executor down.
    Process.unlink(task.pid)

    case Task.yield(task, timeout_ms) || Task.shutdown(task, :brutal_kill) do
      {:ok, {:ok, result}} ->
        result

      {:ok, {kind, reason, stacktrace}} ->
        :erlang.raise(kind, reason, stacktrace)

      {:exit, reason} ->
        exit(reason)

      nil ->
        raise Endurant.TaskTimeoutError,
          message: "task #{inspect(task_key)} did not finish within #{timeout_ms} ms"
    end
  end

  # The body is not linked to its owner, so without this it would keep running
  # after the owner is killed.
  @spec kill_with_owner(pid()) :: pid()
  defp kill_with_owner(owner) do
    body = self()

    spawn(fn ->
      owner_ref = Process.monitor(owner)
      body_ref = Process.monitor(body)

      receive do
        {:DOWN, ^owner_ref, :process, _pid, _reason} -> Process.exit(body, :kill)
        {:DOWN, ^body_ref, :process, _pid, _reason} -> :ok
      end
    end)
  end

  @spec positive_integer(term()) :: pos_integer()
  defp positive_integer(value) when is_integer(value) and value > 0, do: value
  defp positive_integer(_value), do: 1

  @spec format_error(Exception.t()) :: map()
  defp format_error(error) do
    %{module: inspect(error.__struct__), message: Exception.message(error)}
  end

  @spec emit_task(map(), atom(), map(), map()) :: :ok
  defp emit_task(runtime, event, measurements, extra_metadata \\ %{}) do
    Telemetry.emit(
      [:task, event],
      measurements,
      Map.merge(task_telemetry_metadata(runtime), extra_metadata)
    )
  end

  @spec task_telemetry_metadata(map()) :: map()
  defp task_telemetry_metadata(runtime) do
    %{
      instance: Map.get(runtime, :instance),
      node: node(),
      queue: Map.get(runtime, :queue),
      workflow: Map.get(runtime, :workflow),
      version: Map.get(runtime, :version)
    }
  end

  @spec normalize_task_name!(term()) :: String.t()
  defp normalize_task_name!(name) when is_binary(name), do: name

  defp normalize_task_name!(name) do
    raise ArgumentError, "task name must be a string, got: #{inspect(name)}"
  end
end
