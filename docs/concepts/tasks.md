# Tasks

Tasks are durable workflow steps recorded in event history.

Use `task/3` or `task/4` inside `run/2`:

```elixir
result =
  task(input, "fetch_user", fn i ->
    MyApp.Accounts.fetch_user!(i["user_id"])
  end)
```

If you want to know whether a task result was executed in the current run or
reused from workflow history, call `task_source/1` after the task resolves:

```elixir
result =
  task(input, "fetch_user", fn i ->
    MyApp.Accounts.fetch_user!(i["user_id"])
  end)

source = task_source("fetch_user")
```

Task names are important: Endurant keys task results by name. On replay, the
result for the same task name is reused instead of rerunning the task. So each
name can be used only once per run, and replay checks that tasks are called in
the same order with the same input. See [Replay](replay.md).

`task_source/1` returns:

- `:executed` when the task ran in the current workflow execution pass
- `:history` when the result came from existing workflow history during replay

## Task results are JSON

Task results are stored as JSON and read back from history on replay. So that
your workflow sees the same value on the first run and after a restart, the
task returns its result as JSON would give it back:

- atom keys and atom values become strings: `%{status: :ok}` comes back as
  `%{"status" => "ok"}`
- `DateTime`, `Date` and similar values become ISO 8601 strings
- `nil`, booleans, numbers, strings, lists and string-keyed maps are unchanged

```elixir
user = task(input, "fetch_user", fn i -> MyApp.Accounts.fetch_user!(i["user_id"]) end)

# Read results with string keys.
if user["premium"], do: ...
```

A result that JSON cannot represent (a tuple such as `{:ok, id}`, a PID, a
reference, a function, or a struct without a `Jason.Encoder` implementation)
fails the task with `Endurant.SerializationError`. That failure is not retried,
since the task would return the same kind of value again. Return a map instead,
for example `%{"id" => id}`.

Workflow inputs, signal payloads, child workflow results and the workflow's
own result follow the same rule.

## At-least-once execution

If a worker crashes after a side effect succeeds but before it persists
`task_completed`, replay runs the task again. Make side effects idempotent.
For example, pass a stable idempotency key when charging an order.

## Retry

`task/4` supports retry options:

```elixir
invoice =
  task(
    input,
    "issue_invoice",
    fn i -> MyApp.Billing.issue_invoice!(i["order_id"]) end,
    retry: [max_attempts: 3, backoff: :exponential, base_ms: 200, max_ms: 5_000]
  )
```

Supported retry options:

- `max_attempts` (default `3`)
- `backoff` (`:constant` or `:exponential`, default `:exponential`)
- `base_ms` (default `250`)
- `max_ms` (default `30_000`)
- `non_retryable` (default `[]`), see below

The time of the next attempt is recorded in history. If the worker restarts
during the backoff, the retry still waits for the time that is left.

### Errors that should not be retried

Raise `Endurant.NonRetryableError` when another attempt cannot help. The task
fails at once:

```elixir
task(input, "charge", fn i ->
  case MyApp.Payments.charge(i["order_id"]) do
    {:ok, charge} -> %{"charge_id" => charge.id}
    {:error, :card_declined} -> raise Endurant.NonRetryableError, "card declined"
  end
end)
```

To do the same for exceptions you do not raise yourself, list their modules:

```elixir
retry: [max_attempts: 5, non_retryable: [Ecto.NoResultsError, ArgumentError]]
```

### Rescuing a failed task

A task that has used all its attempts, or failed with a non-retryable error,
raises its last error in the workflow. If the workflow rescues it, a replay
raises the same exception again without running the task. Only the module and
the message are stored, so do not branch on other fields of the exception. A
`throw` or `exit` from a task comes back as a `RuntimeError` on replay; raise
an exception if the workflow needs to handle the failure.

## Timeout

A task may run as long as it needs by default. Set `timeout_ms` for work that
can hang, such as a request to another service:

```elixir
quote =
  task(input, "fetch_quote", &MyApp.Quotes.fetch!/1,
    timeout_ms: 10_000,
    retry: [max_attempts: 3]
  )
```

The limit applies to each attempt, not to all of them together. An attempt that
takes longer is killed and fails with `Endurant.TaskTimeoutError`, which is
retried like any other error. `after` blocks in the task do not run, and the
work may already have had an effect, so make it idempotent.

A task with a timeout runs in its own process. It cannot call `task`, `sleep`,
`wait_signal` or `child_workflow` itself; set the timeout on the inner task
instead.

An unknown option, such as `timeout:`, raises `Endurant.TaskOptionError` and
moves the execution to `workflow_error`.
