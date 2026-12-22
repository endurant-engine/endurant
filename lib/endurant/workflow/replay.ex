defmodule Endurant.NondeterminismError do
  @moduledoc """
  Raised when replay does not match the execution's history.

  Every durable step a workflow takes (a task, a sleep, a signal wait, a child
  workflow) is recorded with its position in the run. On replay the workflow
  must take the same steps in the same order, with the same task and child
  inputs. If it does not, the workflow code (or something it depends on, such
  as the current time) changed while the execution was running, and reusing
  recorded results would silently give wrong answers.

  The execution moves to `workflow_error`, so it can be retried after the
  previous code is deployed again. To change a workflow while executions are
  running, bump its `version:` and keep handling the old version in `run/2`
  until those executions have finished.
  """

  defexception [:message]
end

defmodule Endurant.DuplicateStepError do
  @moduledoc """
  Raised when a task, sleep or child workflow name is used twice in one run.

  Results are looked up by name, so the second use would silently get the
  first one's result. The execution moves to `workflow_error` and can be
  retried after the workflow code is fixed.
  """

  defexception [:message]
end

defmodule Endurant.Workflow.Replay do
  @moduledoc false

  # Tracks the durable steps of one pass through `run/2` and checks them
  # against the steps recorded in history.
  #
  # Steps are numbered in the order the workflow calls them: "1", "2", ...
  # Steps called inside a task body are numbered below that task ("3.1",
  # "3.2"), so a task whose result comes from history, and therefore does not
  # run its body again, does not shift the numbers of the steps after it.
  #
  # The state lives in its own process dictionary key, so it is not lost when
  # workflow helpers write back an older copy of the runtime map.

  alias Endurant.Serialization.Fingerprint

  @key :endurant_workflow_replay

  @type step_fields :: %{required(:step) => String.t(), optional(atom()) => term()}

  @spec init([map()]) :: :ok
  def init(history) when is_list(history) do
    {recorded, observations} =
      Enum.reduce(history, {%{}, %{}}, fn event, {recorded, observations} ->
        payload = Map.get(event, :payload) || %{}

        recorded =
          case recorded_step(Map.get(event, :type), payload) do
            {id, step} -> Map.put_new(recorded, id, step)
            nil -> recorded
          end

        observations =
          case field(payload, "observed") do
            %{} = observed ->
              Enum.reduce(observed, observations, fn {position, values}, acc ->
                Map.put_new(acc, to_string(position), normalize_observation(values))
              end)

            _ ->
              observations
          end

        {recorded, observations}
      end)

    Process.put(@key, %{
      recorded: recorded,
      observations: observations,
      scopes: [{"", 0}],
      names: MapSet.new(),
      observed: %{},
      pending: %{}
    })

    :ok
  end

  @spec delete() :: :ok
  def delete do
    Process.delete(@key)
    :ok
  end

  @doc """
  Takes the next step and checks it against history.

  Options:

    * `:unique` - the name may be used only once per run (default `true`)
    * `:input` - the step's input, compared with the recorded input on replay

  Returns the fields to store in the step's first event.
  """
  @spec next_step!(String.t(), String.t(), keyword()) :: step_fields()
  def next_step!(kind, name, opts \\ []) when is_binary(kind) and is_binary(name) do
    state = state()
    [{prefix, count} | outer] = state.scopes
    id = prefix <> Integer.to_string(count + 1)

    if Keyword.get(opts, :unique, true) and MapSet.member?(state.names, {kind, name}) do
      raise Endurant.DuplicateStepError,
        message:
          "#{kind} name #{inspect(name)} is used more than once in this workflow run. " <>
            "Each #{kind} needs its own name (for example include the item id: " <>
            "#{inspect(name <> ":<id>")}), because results are looked up by name."
    end

    input_hash =
      case Keyword.fetch(opts, :input) do
        {:ok, input} -> Fingerprint.fingerprint(input)
        :error -> nil
      end

    check_recorded!(Map.get(state.recorded, id), id, kind, name, input_hash)

    put_state(%{
      state
      | scopes: [{prefix, count + 1} | outer],
        names: MapSet.put(state.names, {kind, name})
    })

    %{step: id}
    |> maybe_put(:input_hash, input_hash)
    |> maybe_put(:observed, if(map_size(state.pending) > 0, do: state.pending))
  end

  @doc """
  Marks the step's event as written, so the observations it carries do not
  need to be written again.
  """
  @spec written(step_fields() | nil) :: :ok
  def written(%{observed: observed}) when is_map(observed) do
    state = state()
    put_state(%{state | pending: Map.drop(state.pending, Map.keys(observed))})
  end

  def written(_fields), do: :ok

  @doc """
  Runs `fun` (a task body) with its own step numbering below `step_id`.

  If the body fails, names it registered are released again, so a retry can
  call the same nested steps.
  """
  @spec in_scope(String.t(), (-> term())) :: term()
  def in_scope(step_id, fun) when is_binary(step_id) and is_function(fun, 0) do
    state = state()
    names = state.names
    put_state(%{state | scopes: [{step_id <> ".", 0} | state.scopes]})

    try do
      fun.()
    catch
      kind, reason ->
        if not control_throw?(kind, reason) do
          current = state()
          put_state(%{current | names: names})
        end

        :erlang.raise(kind, reason, __STACKTRACE__)
    after
      current = state()
      put_state(%{current | scopes: tl(current.scopes)})
    end
  end

  @doc """
  Returns history counters as the workflow saw them at this point of the run.

  The first run reads the live values and records them with the next step
  event. A replay returns the recorded values, so decisions based on them
  (such as when to continue as new) come out the same.
  """
  @spec observe((-> %{history_length: non_neg_integer(), history_size: non_neg_integer()})) ::
          %{history_length: non_neg_integer(), history_size: non_neg_integer()}
  def observe(live_fun) when is_function(live_fun, 0) do
    state = state()
    position = position(state)

    cond do
      Map.has_key?(state.observations, position) ->
        Map.fetch!(state.observations, position)

      Map.has_key?(state.observed, position) ->
        Map.fetch!(state.observed, position)

      true ->
        values = live_fun.()

        put_state(%{
          state
          | observed: Map.put(state.observed, position, values),
            pending: Map.put(state.pending, position, values)
        })

        values
    end
  end

  @doc """
  Fails when history has top-level steps the workflow did not take.

  Called when the run completes or continues as new.
  """
  @spec check_complete!() :: :ok
  def check_complete! do
    state = state()
    {"", taken} = List.last(state.scopes)

    missing =
      state.recorded
      |> Enum.filter(fn {id, _step} ->
        case Integer.parse(id) do
          {n, ""} -> n > taken
          _ -> false
        end
      end)
      |> Enum.sort_by(fn {id, _step} -> String.to_integer(id) end)

    case missing do
      [] ->
        :ok

      [{id, step} | _] ->
        raise Endurant.NondeterminismError,
          message:
            "replay does not match workflow history: the workflow finished after " <>
              "#{taken} step(s), but history continues with #{describe(step)} at step #{id}. " <>
              hint()
    end
  end

  # Internals

  defp check_recorded!(nil, _id, _kind, _name, _input_hash), do: :ok

  defp check_recorded!(recorded, id, kind, name, input_hash) do
    cond do
      recorded.kind != kind or recorded.name != name ->
        raise Endurant.NondeterminismError,
          message:
            "replay does not match workflow history at step #{id}: history recorded " <>
              "#{describe(recorded)}, but the workflow called #{describe(%{kind: kind, name: name})}. " <>
              hint()

      is_binary(recorded.input_hash) and is_binary(input_hash) and
          recorded.input_hash != input_hash ->
        raise Endurant.NondeterminismError,
          message:
            "replay does not match workflow history at step #{id}: " <>
              "#{describe(recorded)} was called with different input than when it was recorded. " <>
              "Inputs must be built only from the workflow input and earlier step results " <>
              "(not from the current time, random values or external reads). " <>
              hint()

      true ->
        :ok
    end
  end

  defp describe(%{kind: kind, name: name}), do: "#{kind} #{inspect(name)}"

  defp hint do
    "The workflow code changed while this execution was running. Deploy the previous code " <>
      "and retry, or keep the old code path under the execution's version and use a new " <>
      "version for the change."
  end

  defp recorded_step(:task_started, payload) do
    with id when is_binary(id) <- field(payload, "step"),
         name when is_binary(name) <- field(payload, "task") do
      {id, %{kind: "task", name: name, input_hash: field(payload, "input_hash")}}
    else
      _ -> nil
    end
  end

  defp recorded_step(:execution_waiting, payload) do
    with id when is_binary(id) <- field(payload, "step") do
      case to_string(field(payload, "mode")) do
        "time" -> {id, %{kind: "sleep", name: field(payload, "wait_key"), input_hash: nil}}
        "signal" -> {id, %{kind: "signal", name: field(payload, "signal"), input_hash: nil}}
        _ -> nil
      end
    else
      _ -> nil
    end
  end

  defp recorded_step(:child_execution_started, payload) do
    with id when is_binary(id) <- field(payload, "step"),
         name when is_binary(name) <- field(payload, "child_key") do
      {id, %{kind: "child", name: name, input_hash: field(payload, "input_hash")}}
    else
      _ -> nil
    end
  end

  defp recorded_step(_type, _payload), do: nil

  defp normalize_observation(values) when is_map(values) do
    %{
      history_length: field(values, "history_length") || 0,
      history_size: field(values, "history_size") || 0
    }
  end

  defp normalize_observation(_values), do: %{history_length: 0, history_size: 0}

  # Payloads read from storage have string keys; payloads built in memory
  # have atom keys.
  defp field(map, key) when is_map(map) do
    case Map.fetch(map, key) do
      {:ok, value} -> value
      :error -> Map.get(map, String.to_existing_atom(key))
    end
  end

  defp position(%{scopes: [{prefix, count} | _]}), do: prefix <> Integer.to_string(count)

  defp control_throw?(:throw, {:endurant_halt, _}), do: true
  defp control_throw?(:throw, {:endurant_wait, _}), do: true
  defp control_throw?(:throw, {:endurant_continue_as_new, _}), do: true
  defp control_throw?(_kind, _reason), do: false

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  defp state do
    case Process.get(@key) do
      nil ->
        :ok = init([])
        Process.get(@key)

      state ->
        state
    end
  end

  defp put_state(state) do
    Process.put(@key, state)
    :ok
  end
end
