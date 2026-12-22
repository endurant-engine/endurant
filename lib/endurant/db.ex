defmodule Endurant.DB do
  @moduledoc false

  @type db_log_option :: false | :debug | :info | :notice | :warning | :error | :critical
  @ecto_query_opt_keys [
    :cache_statement,
    :caller,
    :log,
    :pool_timeout,
    :query_type,
    :telemetry_event,
    :telemetry_options,
    :timeout
  ]
  @ecto_transaction_opt_keys [
    :caller,
    :isolation,
    :log,
    :mode,
    :pool_timeout,
    :telemetry_event,
    :telemetry_options,
    :timeout
  ]

  @spec query!(module(), iodata(), list(), keyword()) :: term()
  def query!(repo, sql, params, opts \\ []) when is_list(params) and is_list(opts) do
    repo.query!(sql, params, merge_log_opt(opts))
  end

  @spec query(module(), iodata(), list(), keyword()) :: term()
  def query(repo, sql, params, opts \\ []) when is_list(params) and is_list(opts) do
    repo.query(sql, params, merge_log_opt(opts))
  end

  @deadlock_retries 3

  @spec transaction(module(), (-> term()), keyword(), keyword()) :: term()
  def transaction(repo, fun, runtime_opts, tx_opts \\ [])
      when is_function(fun, 0) and is_list(runtime_opts) and is_list(tx_opts) do
    tx_opts = merge_log_opt(runtime_opts, tx_opts, :transaction)

    if function_exported?(repo, :in_transaction?, 0) and repo.in_transaction?() do
      repo.transaction(fun, tx_opts)
    else
      transaction_with_deadlock_retry(repo, fun, tx_opts, @deadlock_retries)
    end
  end

  # Terminal transitions lock a parent and its children (or a child and its
  # parent) in different orders, so Postgres can abort one side with a
  # deadlock. The whole transaction was rolled back, so it is safe to rerun.
  @spec transaction_with_deadlock_retry(module(), (-> term()), keyword(), non_neg_integer()) ::
          term()
  defp transaction_with_deadlock_retry(repo, fun, tx_opts, retries_left) do
    repo.transaction(fun, tx_opts)
  rescue
    error in Postgrex.Error ->
      if retries_left > 0 and deadlock?(error) do
        Process.sleep(:rand.uniform(20))
        transaction_with_deadlock_retry(repo, fun, tx_opts, retries_left - 1)
      else
        reraise error, __STACKTRACE__
      end
  end

  @spec deadlock?(Postgrex.Error.t()) :: boolean()
  defp deadlock?(%Postgrex.Error{postgres: %{code: code}}),
    do: code in [:deadlock_detected, :serialization_failure]

  defp deadlock?(_error), do: false

  @spec db_log(keyword()) :: db_log_option()
  def db_log(opts) when is_list(opts) do
    case Keyword.get(opts, :db_log, false) do
      false -> false
      true -> :debug
      level when level in [:debug, :info, :notice, :warning, :error, :critical] -> level
      _ -> false
    end
  end

  @spec merge_log_opt(keyword(), keyword(), :query | :transaction) :: keyword()
  def merge_log_opt(runtime_opts, query_opts \\ [], kind \\ :query)
      when is_list(runtime_opts) and is_list(query_opts) do
    query_opts
    |> ecto_opts(kind)
    |> Keyword.put_new(:log, db_log(runtime_opts))
  end

  @spec ecto_opts(keyword(), :query | :transaction) :: keyword()
  defp ecto_opts(opts, :query) do
    Keyword.take(opts, @ecto_query_opt_keys)
  end

  defp ecto_opts(opts, :transaction) do
    Keyword.take(opts, @ecto_transaction_opt_keys)
  end
end
