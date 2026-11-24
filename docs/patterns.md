# Patterns

Recipes by problem. Read the [guide](README.md#guide) first: the recipes use its terms.

| I need to…                                               | Pattern                                                            |
|----------------------------------------------------------|--------------------------------------------------------------------|
| run several items in a stage at once                     | [SetLimit](guide/1_stages.md#run-several-items-at-once-setlimit)   |
| let batches of different sizes share a limit             | [weights](guide/1_stages.md#weights-limit-by-size-not-by-count)    |
| write to several DBs in parallel                         | [fan-out with pools](guide/2_fan-out.md)                           |
| send each message through its own steps, in order        | [lane](guide/2_fan-out.md#lanes-a-branch-with-its-own-stages)      |
| decide the next tasks from the results of earlier ones   | [rounds](#rounds-decide-the-next-tasks-from-results)               |
| crawl pages or paginate an API                           | [follow-ups](#crawl-or-paginate-tasks-schedule-follow-ups)         |
| run a final step once a group of tasks is done           | [final step](#run-a-final-step-after-a-group-of-tasks)             |
| free the DB slot before CPU work                         | [load, then compute](#load-then-compute-free-the-db-slot-early)    |
| limit the memory that a pool's tasks use                 | [weighted tasks](#limit-memory-weighted-tasks)                     |
| move on while the fan-out's tasks still run              | [FanOut.Retain](#move-on-while-tasks-run-fanoutretain)             |
| keep exclusive access to a resource across two steps     | [Retain](#keep-a-stage-for-later-work-retain)                      |
| finish a stage's work in the background                  | [RetainFor](#finish-a-stages-work-in-the-background-retainfor)     |
| take more messages while the next stage is full          | [grow a batch](#grow-a-batch-while-the-next-stage-is-full)         |
| skip an optional step under load                         | [TryMoveTo](#skip-a-step-under-load-trymoveto)                     |
| send a bad message to a dead-letter queue and commit     | [handle the TaskError](#send-a-bad-message-to-a-dead-letter-queue) |
| drop items that haven't started side effects on shutdown | [UntilShutdown](guide/3_shutdown.md#untilshutdown)                 |
| commit a partial batch on shutdown                       | [partial batch](#commit-a-partial-batch)                           |
| stop one task on shutdown without failing the others     | [abort a task](#stop-a-task-without-failing-the-others)            |
| delete temp files after all work of the item is done     | [Defer](#delete-temp-files-defer)                                  |

## Fan-out work

### Rounds: decide the next tasks from results

**Problem**: the results of one group of tasks decide the next group.
**Shape**: `Schedule`, `Wait`, `Schedule` again, inside one fan-out.

```go
first := true
// planRounds returns iter.Seq[Round] and may look at the results after each yield
for round := range planRounds(batch) {
    if err := dbsWrite.Schedule(ctx,
        db1Write.NewTasks(len(round.db1Rows), round.writeDB1),
        db2Write.NewTasks(len(round.db2Rows), round.writeDB2),
    ); err != nil {
        return err
    }
    if first {
        // enter after the first round is scheduled; with no rounds, skip the fan-out
        first = false
        if err := dbsWrite.MoveTo(ctx); err != nil {
            return err
        }
    }
    // waits for this round; returns a TaskError if a task failed
    if err := dbsWrite.Wait(ctx); err != nil {
        return err
    }
}
return commit.MoveTo(ctx)
```

- The item keeps its fan-out slot between rounds.
- After a failed round the fan-out takes no more tasks from the item: leave it or return the error.

### Crawl or paginate: tasks schedule follow-ups

**Problem**: the work is found while it runs: crawling, directory listing, paginated APIs.
**Shape**: a task calls `Schedule` on its own fan-out to add follow-up tasks.

```go
var visit func(ctx context.Context, url string) error
visit = func(ctx context.Context, url string) error {
    links, err := fetchPage(ctx, url)
    if err != nil {
        return err
    }
    // 0..N follow-ups; never blocks
    return crawl.Schedule(ctx, fetch.NewTasks(len(links), func(ctx context.Context, i int) error {
        return visit(ctx, links[i])
    }))
}

if err := crawl.Schedule(ctx, fetch.NewTask(func(ctx context.Context) error {
    return visit(ctx, seed)
})); err != nil {
    return err
}
if err := crawl.MoveTo(ctx); err != nil {
    return err
}
// waits for the whole tree
if err := commit.MoveTo(ctx); err != nil {
    return err
}
```

- A task schedules with its own `ctx`, before it returns. It must not call `Wait` or `MoveTo`: that panics.
- A failed task cancels the rest of the tree.
- A task that always schedules one more task on a limit-1 pool can starve younger items: see
  [Ordering](reference/ordering.md#starvation).

### Run a final step after a group of tasks

**Problem**: each file is uploaded in parts. When all parts of a file are done, complete the file, while other files
still upload.
**Shape**: the last task of the group schedules the final step.

```go
uploads := c.AddFanOut()
partUpload := uploads.AddPool().SetLimit(8)
complete := uploads.AddPool().SetLimit(2)

// in the ItemProcessor:
tasks := make([]conveyor.Task, len(files))
for i, f := range files {
    left := new(atomic.Int32)
    left.Store(int32(len(f.Parts)))
    tasks[i] = partUpload.NewTasks(len(f.Parts), func(ctx context.Context, p int) error {
        if err := uploadPart(ctx, f, p); err != nil {
            return err
        }
        if left.Add(-1) > 0 {
            return nil
        }
        // the last part of f
        return uploads.Schedule(ctx, complete.NewTask(func(ctx context.Context) error {
            return completeUpload(ctx, f)
        }))
    })
}
if err := uploads.Schedule(ctx, tasks...); err != nil {
    return err
}
if err := uploads.MoveTo(ctx); err != nil {
    return err
}
```

- A task can't wait for other tasks: it holds a pool slot, so waiting could deadlock.
- The final step is part of the same fan-out work: leaving the fan-out waits for it too.

### Load, then compute: free the DB slot early

**Problem**: a task loads data from a DB, then runs in-memory calculations on it. One task that does both keeps its DB
slot during the calculations.
**Shape**: the loading task schedules the calculation on another pool and returns.

```go
c := conveyor.New()
scoring := c.AddFanOut().SetLimit(4)
dbRead := scoring.AddPool().SetLimit(8)              // DB connections
calc := scoring.AddPool().SetLimit(runtime.NumCPU()) // CPU-bound work
publish := c.AddStage()

c.Run(ctx, func(ctx context.Context) error {
    orders := readOrders() // (1) read a batch of orders
    scores := make([]float64, len(orders))

    // (2) one dbRead task per order; each one schedules its calc task
    if err := scoring.Schedule(ctx, dbRead.NewTasks(len(orders), func(ctx context.Context, i int) error {
        history, err := loadHistory(ctx, orders[i].CustomerID)
        if err != nil {
            return err
        }
        // the dbRead slot is freed when this task returns, not when calc is done
        return scoring.Schedule(ctx, calc.NewTask(func(ctx context.Context) error {
            scores[i] = riskScore(orders[i], history)
            return nil
        }))
    })); err != nil {
        return err
    }
    if err := scoring.MoveTo(ctx); err != nil {
        return err
    }

    // (3) waits for all dbRead and calc tasks of this item
    if err := publish.MoveTo(ctx); err != nil {
        return err
    }
    // (4) publish the scores
    return nil
})
```

- Loaded data that waits for a `calc` slot holds no `dbRead` slot. Its amount is bounded by the fan-out's `SetLimit`
  and the number of tasks per item.
- A lane with `dbRead` and `calc` stages keeps a child in `dbRead` until older children enter `calc`
  (see [Ordering](reference/ordering.md#lanes)). Use a lane only when the next step must run in order: see
  [Lane or pools?](guide/2_fan-out.md#lane-or-pools).

### Limit memory: weighted tasks

**Problem**: a pool uploads files and may hold 64 MB in memory at a time.
**Shape**: the pool's limit is a budget; each task takes its size with
[WithWeight](https://pkg.go.dev/github.com/cardinalby/go-conveyor#WithWeight).

```go
upload := fanOut.AddPool().SetLimit(64) // 64 MB of files at a time

// in the ItemProcessor:
tasks := make([]conveyor.Task, len(files))
for i, f := range files {
    tasks[i] = upload.NewTask(func(ctx context.Context) error {
        return uploadFile(ctx, f)
    }, conveyor.WithWeight(max(1, f.SizeMB))) // a weight is at least 1
}
if err := fanOut.Schedule(ctx, tasks...); err != nil {
    return err
}
```

- A task starts when its weight fits. An empty pool runs a heavier task alone: a 100 MB file still uploads.
- Tasks start in order: the tasks behind a heavy task wait for it, also lighter ones.
- `NewTasks(n, fn, WithWeight(w))` gives each of the `n` callbacks the weight `w`.
- On a lane, a child passes `WithWeight` to its own `MoveTo` instead.

### Move on while tasks run: FanOut.Retain

**Problem**: the item can do other work while the fan-out's tasks run, and needs their result only later.
**Shape**: `Retain` the fan-out's work, move on, and wait for the returned
[TaskGroup](https://pkg.go.dev/github.com/cardinalby/go-conveyor#TaskGroup) later.

```go
if err := crawl.Schedule(ctx, roots...); err != nil {
    return err
}
if err := crawl.MoveTo(ctx); err != nil {
    return err
}
group := crawl.Retain(ctx) // the tasks keep running; crawl keeps the item's slot

if err := report.MoveTo(ctx); err != nil { // doesn't wait for the tasks
    return err
}
// (2) report

if err := commit.MoveTo(ctx); err != nil {
    return err
}
if err := group.Wait(ctx); err != nil { // waits for the tasks, holding the commit slot
    return err
}
// (3) commit
```

- The fan-out's slot is freed only when the work is done, so its `SetLimit` still limits the items with work in
  flight.
- After `Retain` the item can't `Schedule` or `Wait` on this fan-out again. Running tasks still can schedule
  follow-ups.
- If the item never calls `group.Wait`, a task error fails the item when the ItemProcessor returns.
- `group.Finished()` is a channel for `select`.

## Holding stages

### Keep a stage for later work: Retain

**Problem**: `stage1` and the `pool1` task use the same resource. No other item may enter `stage1` until the task is
done.
**Shape**: `Retain` keeps the stage's slot after the item moves on, until `release` is called.

```go
if err := stage1.MoveTo(ctx); err != nil {
    return err
}
// (1) use the resource

release := stage1.Retain(ctx)
if err := fanOut.Schedule(ctx,
    pool1.NewTask(func(ctx context.Context) error {
        defer release() // the next item may enter stage1 now
        // (2) use the resource again
        return nil
    }),
    pool2.NewTask(func(ctx context.Context) error {
        // (3) other work, in parallel
        return nil
    }),
); err != nil {
    return err
}
return fanOut.MoveTo(ctx) // stage1 is not released here
```

- The slot is freed when `release` is called **and** the item has moved on.
- `release` may be called from any goroutine, more than once. Each `Retain` needs its own `release`.
- A hold that is never released ends when the item completes.
- Call `Retain` and `RetainFor` while the item is in the stage. After it moved on, they panic.
- `c.StartingStage().Retain(ctx)` holds the read stage: no new item is created until the release. A lane child can
  call `lane.Retain(ctx)` the same way.

### Finish a stage's work in the background: RetainFor

**Problem**: the item finishes its **db1** work while it already writes to **db2**. No other item may enter **db1**
meanwhile.
**Shape**: `RetainFor` runs a task in the background and keeps the stage's slot until the task returns.

```go
if err := db1.MoveTo(ctx); err != nil {
    return err
}
// (1) read from db1, prepare data for db2

db1Group := db1.RetainFor(ctx, func(ctx context.Context) error {
    // (2) write to db1, still holding the db1 slot
    return nil
})

if err := db2.MoveTo(ctx); err != nil { // db1 is still held
    return err
}
// (3) write to db2

if err := commit.MoveTo(ctx); err != nil {
    return err
}
if err := db1Group.Wait(ctx); err != nil { // returns the task's error as a TaskError
    return err
}
// (4) commit
```

![retain previous stage](res/readme/retain.svg)

- Call `db1Group.Wait` before `commit.MoveTo` to wait in **db2** instead of **commit**.
- If the item never calls `Wait`, a task error fails the item when the ItemProcessor returns.
- The task's `ctx` is canceled when the ItemProcessor returns an error. Return nil to let the task finish.

### Grow a batch while the next stage is full

**Problem**: **fetch** is full, so the item waits at its door with a closed batch. Messages that arrive meanwhile wait
for the next batch.
**Shape**: while `MoveTo` waits, a `RetainFor` task on the read stage reads more messages. A
[DynamicWeight](https://pkg.go.dev/github.com/cardinalby/go-conveyor#DynamicWeight) keeps the item's weight equal to
the batch size.

```go
fetch := c.AddStage().SetLimit(300) // up to 300 messages

c.Run(ctx, func(ctx context.Context) error {
    batch, err := readBuffered(ctx) // (1) wait for one message, then take all that are buffered
    if err != nil {
        return err
    }
    size := conveyor.NewDynamicWeight(len(batch))

    entered, err := fetch.TryMoveTo(ctx, size) // (2) fetch has room: enter at once
    if err != nil {
        return err
    }
    if !entered {
        // (3) fetch is full: read more until the item is in
        readCtx, stop := context.WithCancel(ctx)
        defer stop()
        more := c.StartingStage().RetainFor(ctx, func(context.Context) error {
            for len(batch) < maxBatch {
                msg, err := reader.Fetch(readCtx)
                if err != nil {
                    if readCtx.Err() != nil {
                        return nil // stopped
                    }
                    return err
                }
                batch = append(batch, msg)
                size.Set(len(batch))
            }
            return nil
        })
        if err := fetch.MoveTo(ctx, size); err != nil {
            return err
        }
        stop()
        if err := more.Wait(ctx); err != nil {
            return err
        }
    }
    // (4) the batch is complete: fetch more data for it
    // ...
})
```

- `RetainFor` keeps the read stage until the task returns. The next item is created after that, so only one item
  reads at a time.
- Don't use `batch` between `RetainFor` and `more.Wait`: the task writes to it.
- **fetch** takes the weight the item has when it enters. Later `Set` calls change nothing: a message read after
  that, before `stop` takes effect, is in the batch but not in the weight. `size.Weight()` returns what **fetch**
  took.
- A batch that grows needs more room. A batch heavier than the limit enters only an empty stage, so keep `maxBatch`
  at or below the limit.
- If the next node's limit counts items, leave out the `DynamicWeight`. The rest is the same, also for a fan-out.
- To keep a partial batch on shutdown, derive `readCtx` from an `UntilShutdown` context
  (see [partial batch](#commit-a-partial-batch)).
- In the [Observer](guide/4_observability.md), the wait counts as `Waited` of **fetch**, as for a plain `MoveTo`.

## Optional steps

### Skip a step under load: TryMoveTo

**Problem**: **enrich** asks a slow service. Use it if it has a free slot, else skip it instead of waiting.
**Shape**: [TryMoveTo](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Stage.TryMoveTo) enters only if it can
do it now.

```go
entered, err := enrich.TryMoveTo(ctx)
if err != nil {
    return err
}
if entered {
    batch.meta = fetchMeta(ctx, batch)
}
// not entered: the item is still in the previous stage

if err := write.MoveTo(ctx); err != nil {
    return err
}
```

- `entered == false` means nothing happened: the item may try again later or enter with `MoveTo`.
- It doesn't use the waiting room and doesn't pass items waiting there.
- On a fan-out, busy pools don't make it decline. Work scheduled before the call stays for a later entry.
- Out of a fan-out, it declines while the fan-out's tasks still run.

## Errors

### Send a bad message to a dead-letter queue

**Problem**: a task fails on a bad message. Send the message to a dead-letter queue and still commit the batch.
**Shape**: handle the `TaskError` that the leave returns, then move on.

```go
if err := commit.MoveTo(ctx); err != nil {
    var te conveyor.TaskError
    if !errors.As(err, &te) {
        return err // shutdown or the item's context: not a task error
    }
    if err := deadLetter(msg, te.Unwrap()); err != nil {
        return err
    }
    if err := commit.MoveTo(ctx); err != nil { // the item is still in the fan-out: move on
        return err
    }
}
```

`te.Unit()` is the pool or lane where the task ran. More rules: [Errors](reference/errors.md).

## On shutdown

### Commit a partial batch

**Problem**: shutdown begins while the item reads a batch. Process and commit what was read.
**Shape**: read with an [UntilShutdown](guide/3_shutdown.md#untilshutdown) context, then go on with `ctx`.

```go
pre := conveyor.UntilShutdown(ctx)
var batch []Msg
for len(batch) < batchSize {
    msg, err := reader.Fetch(pre)
    if err != nil {
        if ctx.Err() != nil {
            return err // the conveyor canceled the item: an abort
        }
        if pre.Err() != nil {
            break // shutdown: go on with what was read
        }
        return err
    }
    batch = append(batch, msg)
}
if len(batch) == 0 {
    return nil
}
if err := write.MoveTo(ctx); err != nil {
    return err
}
// ...
```

Check `ctx.Err()` before `pre.Err()`: when `ctx` is done, `pre` is done too.

### Stop a task without failing the others

**Problem**: on shutdown, a task that fetches pages should stop, but the write task of the same item must finish.
**Shape**: the task returns `ShutdownCause(pre, err)`: an abort of this task, not a failure.

```go
err := fo.Schedule(ctx,
    writes.NewTask(func(ctx context.Context) error {
        return db.Write(ctx, msg) // must finish
    }),
    fetches.NewTask(func(ctx context.Context) error {
        pre := conveyor.UntilShutdown(ctx)
        for _, page := range pages {
            if err := fetchPage(pre, page); err != nil {
                return conveyor.ShutdownCause(pre, err) // on shutdown: an abort, the write goes on
            }
        }
        return nil
    }),
)
if err != nil {
    return err
}
if err := fo.MoveTo(ctx); err != nil {
    return err
}
if err := commit.MoveTo(ctx); err != nil { // waits for the write
    return err // a ShutdownError: skip the commit, the item is aborted
}
return broker.Commit(ctx, msg)
```

A plain error from `fetchPage` would be a failure: it cancels the write.

## Resources

### Delete temp files: Defer

**Problem**: the item saves a document to a temp file and uploads it in the background. Go's `defer` would delete the
file when the ItemProcessor returns, maybe while the upload still reads it.
**Shape**: [Conveyor.Defer](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Conveyor) runs a function when the
item **and all its work** have completed.

```go
path, err := fetchNextDocument(ctx) // saves it to a temp file
if err != nil {
    return err
}
c.Defer(ctx, func(error) { os.Remove(path) })

if err := upload.MoveTo(ctx); err != nil {
    return err
}
uploaded := upload.RetainFor(ctx, func(ctx context.Context) error {
    return storage.Upload(ctx, path)
})
if err := index.MoveTo(ctx); err != nil {
    return err // the upload may still read the file
}
if err := search.Index(ctx, path); err != nil {
    return err
}
return uploaded.Wait(ctx)
```

- The function runs whether the item succeeded, failed or was aborted. Its argument is the item's error.
- Functions run in reverse order of registration, like Go's `defer`.
- Don't use nodes in it. The item's context is canceled by then: use `context.WithoutCancel(ctx)` for calls.
- It may be registered from a task or a lane child, with their `ctx`. It still runs when the whole item completes.
- The item counts in `SetItemLimit` and the Observer's `InFlight` until the function returns, and `Run` waits for it. Keep
  it short.

---

[⬅ Observability](guide/4_observability.md) | [Reference: Ordering ➡](reference/ordering.md)
