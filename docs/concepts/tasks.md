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
- `backoff` (`:constant` or `:exponential`)
- `base_ms` (default `250`)
- `max_ms` (default `30_000`)

#
