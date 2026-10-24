# Shutdown

The pipeline runs until the context passed to `Run` is canceled, or an item fails: it returns an error, or a task error
it never joined. Then:
1. **Shutdown begins**: no new items are created.
2. **Drain**: items already in the pipeline finish.
3. **Drain timeout** (optional, see [below](#drain-timeout)): the contexts of the remaining items are canceled.

An item that fails or is aborted (see [below](#failures-and-aborts)) cancels all younger items at once. So a younger
item never enters a node that the failed item did not enter, and **commit** never commits offsets past a failed batch.
Keep the commit in its own stage.

Any error the ItemProcessor returns cancels the item's context, and with it the item's tasks that still run. Only a
nil return lets them finish.

## What Run returns

`Run` returns what began the shutdown:

| Result                      | When                                 | `Unwrap` gives                   |
|-----------------------------|--------------------------------------|----------------------------------|
| `ItemError`                 | an item failed first                 | the item's own error             |
| `ShutdownError`             | the `Run` context was canceled first | the context's cancellation cause |
| `ErrConveyorAlreadyRunning` | `Run` is already running             | -                                |
| `nil`                       | nothing happened                     | -                                |

```go
err := c.Run(ctx, proc)

switch e := err.(type) {
case nil:
case conveyor.ItemError:
    // e.Unit() is the node where the item failed
    log.Printf("item failed at %s: %v", e.Unit(), e.Unwrap())
case conveyor.ShutdownError:
    log.Printf("stopped: %v", e.Unwrap())
}
```

`ItemError` and `ShutdownError` are both `RunError`s. `DrainError()` returns the first failure among the items that
were draining, or the drain timeout. To see every failure, log it where it happens: in the ItemProcessor or in a task.

## Failures and aborts

When the conveyor stops an item, the item's node methods return a `ShutdownError`. An item that returns it is
**aborted**: this is not a failure and is not reported. Any other error is a failure, also one that wraps
`context.Canceled`. Details: [Errors](../reference/errors.md#failures-and-aborts).

## UntilShutdown

Reading and **fetch** have no side effects. An item that hasn't reached **dbsWrite** yet can be dropped when shutdown
begins, instead of running the whole pipeline.
[`UntilShutdown(ctx)`](https://pkg.go.dev/github.com/cardinalby/go-conveyor#UntilShutdown) returns a context that is
also done when shutdown begins:

```go
c.Run(ctx, func(ctx context.Context) error {
    pre := conveyor.UntilShutdown(ctx) // done when shutdown begins
    batch, err := reader.Fetch(pre)
    if err != nil {
        // a ShutdownError if pre stopped the call: an abort, not a failure
        return conveyor.ShutdownCause(pre, err)
    }
    if err := fetch.MoveTo(pre); err != nil {
        return err
    }
    meta, err := fetchMeta(pre, batch)
    if err != nil {
        return conveyor.ShutdownCause(pre, err)
    }
    if err := dbsWrite.Schedule(ctx, writeTasks(batch, meta)...); err != nil {
        return err
    }
    if err := dbsWrite.MoveTo(pre); err != nil { // the last call with pre
        return err
    }
    // the writes have started: from here on use ctx, the item finishes
    if err := commit.MoveTo(ctx); err != nil {
        return err
    }
    return reader.Commit(ctx, batch)
})
```

- Use `pre` while dropping the item is safe: nothing is done yet that must be finished or undone.
- `MoveTo(pre)` only stops the wait to enter the node. Never use `pre` for a side effect itself.
- Pass the error of a call made with `pre` through `ShutdownCause(pre, err)`. Returned as is, it wraps
  `context.Canceled` and counts as a failure.
- Call `UntilShutdown` once per item, and derive other contexts from its result.

[Patterns](../patterns.md#on-shutdown) show how to commit a partial batch and how to stop one task without failing the
others.

## Drain timeout

By default, items in flight finish on their own. To limit how long they may run after shutdown begins:

```go
c := conveyor.New(conveyor.WithDrainTimeout(30 * time.Second))
```

30 seconds after shutdown begins, the contexts of the remaining items are canceled. Code that ignores `ctx` is not
interrupted. If the limit depends on the shutdown cause, use
[`WithDrainContext`](https://pkg.go.dev/github.com/cardinalby/go-conveyor#WithDrainContext).

---

[⬅ Fan-out](2_fan-out.md) | [Observability ➡](4_observability.md)
