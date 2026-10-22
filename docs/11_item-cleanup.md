# Item cleanup with Defer

Go's `defer` in the ItemProcessor runs when the processor returns. Work the item started may still be running at that
moment: a `RetainFor` task, or fan-out work the processor did not wait for. This often happens on an early
`return err`. [Conveyor.Defer](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Conveyor) runs a function once
the item **and all its work** have completed.

Each item saves a document to a temp file, uploads it to storage in the background and indexes it for search:

```go
c := conveyor.New()
upload := c.AddStage()
index := c.AddStage()

c.Run(ctx, func(ctx context.Context) error {
    path, err := fetchNextDocument(ctx) // saves it to a temp file
    if err != nil {
        return err
    }
    c.Defer(ctx, func(error) { os.Remove(path) })

    if err := upload.MoveTo(ctx); err != nil {
        return err
    }
    uploaded := upload.RetainFor(ctx, func(ctx context.Context) error {
        return storage.Upload(ctx, path) // runs while the item is indexed
    })

    if err := index.MoveTo(ctx); err != nil {
        return err // the upload may still read the file
    }
    if err := search.Index(ctx, path); err != nil {
        return err // the same
    }
    return uploaded.Wait(ctx)
})
```

With `defer os.Remove(path)`, an indexing error would remove the file while the upload still reads it. `c.Defer`
removes it after the upload has returned, on every path.

- `fn` runs whether the item succeeded, failed or was aborted. Its argument is the item's outcome: `nil`, the item's
  error, or a `ShutdownError` if the conveyor aborted it.
- Functions run last registered first, like Go's `defer`.
- `fn` runs after the item has left all nodes, so other items do not wait for it. Do not use nodes in `fn`. The
  item's context is canceled by then: use `context.WithoutCancel(ctx)` if a call needs a context.
- The item counts against `SetItemLimit` and in `Stats().InFlight` until `fn` returns. `Run` waits for `fn`, also
  after the [drain timeout](9_shutdown.md), so keep `fn` short.

## Register from a task

`ctx` may be the context of any work the item started: a fan-out task, a lane child, a `RetainFor` task. Use it when
a task creates something that a later stage of the item uses. Here each task downloads one chunk of a large file to
its own temp file, and a later stage merges the chunks:

```go
paths := make([]string, len(chunks))
err := fanOut.Schedule(ctx, pool.NewTasks(len(chunks), func(ctx context.Context, i int) error {
    f, err := os.CreateTemp("", "chunk-*")
    if err != nil {
        return err
    }
    c.Defer(ctx, func(error) { os.Remove(f.Name()) }) // after the later stage too
    defer f.Close()                                   // at the end of the task: Go's defer
    paths[i] = f.Name()
    return downloadChunk(ctx, chunks[i], f)
}))
if err != nil {
    return err
}
```

`fn` always runs once the whole item has completed, also when `ctx` is a lane child's. For cleanup at the end of a
task or a lane child, use Go's `defer` in its callback, and wait there for the work that still uses the resource
(`TaskGroup.Wait`).

---

| Prev                             |
|----------------------------------|
| [⬅ Design FAQ](10_design_faq.md) |
