# Replay and changing workflows

When an execution resumes on a new worker (after a restart, a crash, or a
release from the cache), Endurant runs `run/2` again from the start. Steps that
already happened are not repeated: task results, sleeps, signals and child
workflows come back from the execution's history. This is called replay.

Replay only gives the right answer if the workflow takes the same steps as the
first time. Endurant checks that it does.

## What is checked

Every durable step is recorded with its position in the run:

- `task/3,4`, `task_async/3,4` and each item of `task_async_stream/3,4`
- `sleep/2,3`
- `wait_signal/1,2`
- `child_workflow/3,4` and `child_workflow_async/3,4`

Steps called inside a task body are numbered below that task, so a task whose
result comes from history (and does not run its body again) does not shift the
steps after it.

On replay, each step must match the recorded one:

- the same kind of step with the same name
- for tasks and child workflows, the same input
- no recorded steps left over when the workflow finishes or continues as new

If a step does not match, the execution raises `Endurant.NondeterminismError`
and moves to `workflow_error`. The error names the step, what history recorded
and what the workflow called. Nothing is reused from history past that point.

## Names must be unique within a run

Results are looked up by name, so a task, sleep or child workflow name can be
used only once per run. Using a name twice raises
`Endurant.DuplicateStepError` and moves the execution to `workflow_error`:

```elixir
# Wrong: every iteration reuses the first result.
for item <- items, do: task(item, "process", &process/1)

# Right: one name per item.
for item <- items, do: task(item, "process:#{item["id"]}", &process/1)
```

To let an execution that already hit this error continue, keep the first use's
name as it was and rename only the later ones. Renaming the first use too no
longer matches the recorded history.

`wait_signal/1,2` is the exception: waiting for the same signal name again
takes the next signal.

## Inputs must be deterministic

Build task and child inputs only from the workflow input and earlier step
results. Reading the current time, a random value or a database row directly
in workflow code gives a different input on replay. Do it inside a task
instead, so the value is recorded:

```elixir
# Wrong: a different timestamp on every replay.
task(%{"at" => DateTime.utc_now()}, "audit", &write_audit/1)

# Right: the timestamp is recorded once.
now = task(nil, "now", fn _ -> DateTime.utc_now() end)
task(%{"at" => now}, "audit", &write_audit/1)
```

## History counters

`history_length/0` and `history_size/0` return the value the first run saw at
the same point, not the current total. So a check like

```elixir
if history_length() > 10_000, do: continue_as_new(state)
```

makes the same decision on every replay.

## Changing a workflow

Executions keep running the version they started with. To change what a
workflow does while executions are running, bump `version:` and keep the old
path in `run/2` until those executions have finished:

```elixir
use Endurant.Workflow, version: "2"

def run("1", input), do: run_v1(input)
def run("2", input), do: run_v2(input)
```

Changes that do not alter steps (logging, how a result is used after the last
step, the code inside a task body that calls no other steps) are safe without a
new version.

## Recovering from a mismatch

An execution in `workflow_error` is retried automatically with backoff (see
`workflow_error_retry/1`), or immediately with `Endurant.resume_workflow_error/1`.
Deploy the previous code, or add the old path under the execution's version,
and the next retry continues where it stopped.
