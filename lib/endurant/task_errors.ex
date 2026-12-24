defmodule Endurant.NonRetryableError do
  @moduledoc """
  Raise this inside a task when trying again cannot help.

  The task fails at once, whatever its `:max_attempts`:

      task(input, "charge", fn i ->
        case MyApp.Payments.charge(i["order_id"]) do
          {:ok, charge} -> %{"charge_id" => charge.id}
          {:error, :card_declined} -> raise Endurant.NonRetryableError, "card declined"
        end
      end)

  To treat existing exceptions the same way, list them in the task's
  `retry: [non_retryable: [...]]` option.
  """

  defexception message: "task failed and must not be retried"
end

defmodule Endurant.TaskTimeoutError do
  @moduledoc """
  Raised when a task attempt runs longer than its `:timeout_ms`.

  A timeout counts as a failed attempt and is retried like any other error.
  List this module in `retry: [non_retryable: [...]]` to fail at once instead.
  """

  defexception message: "task attempt timed out"
end

defmodule Endurant.TaskOptionError do
  @moduledoc """
  Raised when a task is called with an unknown or invalid option.

  The execution moves to `workflow_error` and can be retried after the workflow
  code is fixed.
  """

  defexception [:message]
end
