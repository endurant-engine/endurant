defmodule Endurant.Scheduler do
  @moduledoc false

  use GenServer

  alias Endurant.Crons
  alias Endurant.Schedules
  alias Endurant.Settings

  @default_prefix "public"
  @default_lease_ms 30_000
  @default_heartbeat_ms 10_000
  @default_retry_ms 2_000
  @default_dispatch_ms 250
  @default_dispatch_limit 50

  defstruct [
    :instance,
    :setting_id,
    :owner,
    :lease_ms,
    :heartbeat_ms,
    :retry_ms,
    :dispatch_ms,
    :dispatch_limit,
    :runtime_opts,
    :fence,
    active?: false
  ]

  @type state :: %__MODULE__{
          instance: atom() | String.t(),
          setting_id: String.t(),
          owner: String.t(),
          lease_ms: pos_integer(),
          heartbeat_ms: pos_integer(),
          retry_ms: pos_integer(),
          dispatch_ms: pos_integer(),
          dispatch_limit: pos_integer(),
          runtime_opts: keyword(),
          fence: non_neg_integer() | nil,
          active?: boolean()
        }

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.get(opts, :name))
  end

  @spec setting_id(atom() | String.t()) :: String.t()
  def setting_id(instance) when is_atom(instance) do
    "scheduler:" <> Atom.to_string(instance)
  end

  def setting_id(instance) when is_binary(instance) do
    "scheduler:" <> instance
  end

  @impl true
  def init(opts) do
    # Without this, terminate/2 is skipped on shutdown and the lease stays held
    # until it expires.
    Process.flag(:trap_exit, true)

    instance = Keyword.fetch!(opts, :instance)
    repo = Keyword.fetch!(opts, :repo)
    prefix = Keyword.get(opts, :prefix, @default_prefix)
    lease_ms = positive_integer(Keyword.get(opts, :lease_ms, @default_lease_ms), :lease_ms)

    heartbeat_ms =
      positive_integer(Keyword.get(opts, :heartbeat_ms, @default_heartbeat_ms), :heartbeat_ms)

    retry_ms = positive_integer(Keyword.get(opts, :retry_ms, @default_retry_ms), :retry_ms)

    dispatch_ms =
      positive_integer(Keyword.get(opts, :dispatch_ms, @default_dispatch_ms), :dispatch_ms)

    dispatch_limit =
      positive_integer(
        Keyword.get(opts, :dispatch_limit, @default_dispatch_limit),
        :dispatch_limit
      )

    state = %__MODULE__{
      instance: instance,
      setting_id: Keyword.get(opts, :setting_id, setting_id(instance)),
      owner: owner_id(instance),
      lease_ms: lease_ms,
      heartbeat_ms: heartbeat_ms,
      retry_ms: retry_ms,
      dispatch_ms: dispatch_ms,
      dispatch_limit: dispatch_limit,
      runtime_opts: [repo: repo, prefix: prefix]
    }

    {:ok, state, {:continue, :acquire}}
  end

  @impl true
  def handle_continue(:acquire, %__MODULE__{} = state) do
    {:noreply, try_acquire(state)}
  end

  @impl true
  def handle_info(:retry_acquire, %__MODULE__{} = state) do
    {:noreply, try_acquire(state)}
  end

  @impl true
  def handle_info({:heartbeat, fence}, %__MODULE__{active?: true, fence: fence} = state) do
    case Settings.heartbeat_lease(
           state.setting_id,
           state.owner,
           state.lease_ms,
           state.runtime_opts
         ) do
      :ok ->
        schedule({:heartbeat, state.fence}, state.heartbeat_ms)
        {:noreply, state}

      {:error, :lock_lost} ->
        # Try again right away: if the lease row was reset or removed this
        # node can take it back at once; if another node holds it, the claim
        # returns :busy and falls back to the normal retry interval.
        schedule(:retry_acquire, 0)
        {:noreply, %{state | active?: false, fence: nil}}

      {:error, :transient_db} ->
        schedule(:retry_acquire, state.retry_ms)
        {:noreply, %{state | active?: false, fence: nil}}
    end
  end

  def handle_info({:heartbeat, _}, %__MODULE__{} = state) do
    {:noreply, state}
  end

  @impl true
  def handle_info({:dispatch, fence}, %__MODULE__{active?: true, fence: fence} = state) do
    case dispatch_if_owner(state) do
      {:ok, :dispatched} ->
        schedule({:dispatch, state.fence}, state.dispatch_ms)
        {:noreply, state}

      _ ->
        schedule(:retry_acquire, 0)
        {:noreply, %{state | active?: false, fence: nil}}
    end
  end

  def handle_info({:dispatch, _}, %__MODULE__{} = state) do
    {:noreply, state}
  end

  def handle_info({:EXIT, _from, :normal}, %__MODULE__{} = state) do
    {:noreply, state}
  end

  def handle_info({:EXIT, _from, reason}, %__MODULE__{} = state) do
    {:stop, reason, state}
  end

  defp dispatch_if_owner(state) do
    opts = state.runtime_opts

    sql = """
    SELECT 1 FROM #{opts[:prefix]}.endurant_settings
    WHERE id = $1 AND value->>'owner' = $2 AND (value->>'fence')::bigint = $3
      AND (value->>'lease_until_ms')::bigint > floor(extract(epoch from clock_timestamp()) * 1000)
    FOR SHARE
    """

    Endurant.DB.transaction(
      opts[:repo],
      fn ->
        case Endurant.DB.query!(opts[:repo], sql, [state.setting_id, state.owner, state.fence]).rows do
          [[1]] ->
            Crons.dispatch_due(state.dispatch_limit, opts)
            Schedules.dispatch_due(state.dispatch_limit, opts)
            :dispatched

          [] ->
            :lock_lost
        end
      end,
      opts
    )
  rescue
    DBConnection.ConnectionError -> {:error, :transient_db}
  end

  @impl true
  def terminate(_reason, %__MODULE__{active?: true} = state) do
    _ = Settings.release_lease(state.setting_id, state.owner, state.runtime_opts)
    :ok
  end

  def terminate(_reason, %__MODULE__{}) do
    :ok
  end

  @spec try_acquire(state()) :: state()
  defp try_acquire(%__MODULE__{} = state) do
    case Settings.claim_lease(state.setting_id, state.owner, state.lease_ms, state.runtime_opts) do
      {:ok, fence} ->
        schedule({:heartbeat, fence}, state.heartbeat_ms)
        schedule({:dispatch, fence}, 0)
        %{state | active?: true, fence: fence}

      :busy ->
        schedule(:retry_acquire, state.retry_ms)
        %{state | active?: false, fence: nil}

      {:error, :transient_db} ->
        schedule(:retry_acquire, state.retry_ms)
        %{state | active?: false, fence: nil}
    end
  end

  @spec schedule(term(), non_neg_integer()) :: reference()
  defp schedule(message, delay_ms) do
    Process.send_after(self(), message, delay_ms)
  end

  @spec owner_id(atom() | String.t()) :: String.t()
  defp owner_id(instance) do
    uniq = System.unique_integer([:positive, :monotonic])
    "#{node()}:#{inspect(instance)}:#{uniq}"
  end

  @spec positive_integer(term(), atom()) :: pos_integer()
  defp positive_integer(value, _name) when is_integer(value) and value > 0, do: value

  defp positive_integer(value, name) do
    raise ArgumentError, "#{inspect(name)} must be a positive integer, got: #{inspect(value)}"
  end
end
