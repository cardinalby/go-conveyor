# Errors

## Task errors

The tasks of one item at one fan-out, follow-ups included, form its **body**. A task error doesn't cancel the item.
It fails the body, like `errgroup.WithContext`:
- the other tasks of the body see their `ctx` canceled
- queued tasks of the body are dropped
- `Schedule` into the body returns the error

## Joins

A **join** waits until the tasks have stopped, then returns nil or the first error as a
[TaskError](https://pkg.go.dev/github.com/cardinalby/go-conveyor#TaskError). Joins are:
- the `MoveTo` / `TryMoveTo` that leaves the fan-out
- `FanOut.Wait`
- `TaskGroup.Wait`, after `FanOut.Retain` or `RetainFor`

`TaskError.Unwrap` gives the task's own error, `Unit` the pool, lane or stage where it ran. The text is
`"<unit> task: <err>"`.

- A failed leave closes the body but keeps the item in the fan-out. The next `MoveTo` moves on.
- After a failed `Wait` the body takes no more tasks: leave the fan-out or return the error.
- If the item or the call `ctx` is canceled before the tasks stop, the join returns that cause and joins nothing. If
  the conveyor canceled the item, the join returns the `ShutdownError`, never a `TaskError`.
- An error of tasks the item never joined fails the item when the ItemProcessor returns.
- The item's slots are freed only after all its tasks have stopped.

## Failures and aborts

An item is **aborted** when:
- its error is or wraps a `ShutdownError`: from a node method, or from `ShutdownCause(pre, err)` for a call made with
  an `UntilShutdown` context;
- the conveyor canceled it: it is younger than a failed or aborted item, or the drain timed out. Then any error it
  returns is an abort.

Any other error is a **failure**, also one that wraps `context.Canceled`. Both cancel all younger items. An abort is
never reported. An item that sees shutdown but goes on and returns nil is not aborted and cancels nothing.

## What Run reports

`Run` returns what began the shutdown (see [Shutdown](../guide/3_shutdown.md#what-run-returns)).
`RunError.DrainError()` tells how the items in flight finished:
- nil: they finished without failures.
- an `ItemError`: the first of them that failed. For example, the `Run` context is canceled, then an item fails to
  commit: `Run` returns a `ShutdownError`, and `DrainError()` has the commit failure.
- the drain context's cause, e.g. `context.DeadlineExceeded`: the drain timed out, and the remaining items were
  canceled.

`DrainError()` never repeats what began the shutdown, and reports only the first failure.

Use a type switch to learn what began the shutdown. `errors.As` and `errors.Is` search the whole chain: an item aborted
because an earlier item failed has a `ShutdownError` context cause that wraps that `ItemError`. So
`errors.As(cause, &itemErr)` is true although this item didn't fail.

## Task errors on shutdown

The error of a pool task, a lane child or a `RetainFor` task:
- **The conveyor canceled the item**: any error the task returns is an abort. The join returns the `ShutdownError`.
- **The task returns a `ShutdownError`**, e.g. `ShutdownCause(pre, err)`: an abort of this task. The other tasks go
  on, and the join returns the `ShutdownError` when they have stopped.
- **The task returns any other error**, also one that wraps `context.Canceled`: a failure. The other tasks are
  canceled, and the join returns a `TaskError`.

If the ItemProcessor returns the join's error, a `ShutdownError` aborts the item and a `TaskError` fails it. The same
holds for tasks it never joined. Example: [Stop a task without failing the others](../patterns.md#stop-a-task-without-failing-the-others).

## Misuse

Node methods return an error for runtime conditions: cancellation, shutdown, task errors, `ErrForeignContext`,
`ErrStaleContext`. They panic on misuse: moving backward, entering a node twice, a lane's node with the item's
context, a conveyor node with a child's context, `Wait` or `MoveTo` from a task. The method docs list each case.

---

[⬅ Backpressure](backpressure.md) | [Design FAQ ➡](../design_faq.md)
