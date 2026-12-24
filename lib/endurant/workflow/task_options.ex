defmodule Endurant.Workflow.TaskOptions do
  @moduledoc false

  @task_keys [:retry, :timeout_ms]
  @retry_keys [:max_attempts, :backoff, :base_ms, :max_ms, :non_retryable]

  # These are raised for values that will be the same on every attempt.
  @never_retried [Endurant.NonRetryableError, Endurant.SerializationError]

  @doc """
  Checks task options before the task is started.

  Unknown keys are rejected: a misspelled `:timeout_ms` would otherwise leave
  the task without a limit and nobody would notice.
  """
  @spec validate!(keyword(), [atom()]) :: :ok
  def validate!(opts, extra_keys \\ []) do
    check_keys!(opts, @task_keys ++ extra_keys, "task")
    check!(timeout_ms(opts), &(&1 == :infinity or positive?(&1)), ":timeout_ms", timeout_hint())

    retry = Keyword.get(opts, :retry, [])
    check_keys!(retry, @retry_keys, ":retry")

    for key <- [:max_attempts, :base_ms, :max_ms], Keyword.has_key?(retry, key) do
      check!(retry[key], &positive?/1, ":retry[#{inspect(key)}]", "a positive integer")
    end

    check!(
      Keyword.get(retry, :backoff, :exponential),
      &(&1 in [:constant, :exponential]),
      ":retry[:backoff]",
      ":constant or :exponential"
    )

    check!(
      Keyword.get(retry, :non_retryable, []),
      &(is_list(&1) and Enum.all?(&1, fn module -> is_atom(module) end)),
      ":retry[:non_retryable]",
      "a list of exception modules"
    )
  end

  @spec timeout_ms(keyword()) :: timeout()
  def timeout_ms(opts), do: Keyword.get(opts, :timeout_ms, :infinity)

  @spec max_attempts(keyword()) :: pos_integer()
  def max_attempts(opts), do: opts |> retry() |> Keyword.get(:max_attempts, 3)

  @spec retry?(pos_integer(), keyword(), atom(), term()) :: boolean()
  def retry?(attempt, opts, kind, reason) do
    attempt < max_attempts(opts) and not non_retryable?(opts, kind, reason)
  end

  @spec retry_delay_ms(pos_integer(), keyword()) :: pos_integer()
  def retry_delay_ms(attempt, opts) do
    retry = retry(opts)
    base = Keyword.get(retry, :base_ms, 250)
    max_delay = Keyword.get(retry, :max_ms, 30_000)

    case Keyword.get(retry, :backoff, :exponential) do
      :constant -> min(base, max_delay)
      # The exponent is capped, so a large attempt count cannot overflow.
      :exponential -> min(base * Integer.pow(2, min(attempt - 1, 40)), max_delay)
    end
  end

  defp non_retryable?(opts, :error, %module{}) do
    module in @never_retried or module in Keyword.get(retry(opts), :non_retryable, [])
  end

  defp non_retryable?(_opts, _kind, _reason), do: false

  defp retry(opts), do: Keyword.get(opts, :retry, [])

  defp positive?(value), do: is_integer(value) and value > 0

  defp timeout_hint, do: "a positive integer or :infinity"

  defp check!(value, valid?, name, expected) do
    if valid?.(value) do
      :ok
    else
      raise Endurant.TaskOptionError,
        message: "#{name} must be #{expected}, got: #{inspect(value)}"
    end
  end

  defp check_keys!(opts, allowed, name) do
    if not Keyword.keyword?(opts) do
      raise Endurant.TaskOptionError,
        message: "#{name} options must be a keyword list, got: #{inspect(opts)}"
    end

    case opts |> Keyword.keys() |> Enum.uniq() |> Enum.reject(&(&1 in allowed)) do
      [] ->
        :ok

      unknown ->
        raise Endurant.TaskOptionError,
          message:
            "unknown #{name} option(s) #{inspect(unknown)}; " <>
              "supported: #{inspect(allowed)}"
    end
  end
end
