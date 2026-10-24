# Fan-out

Now **write** must write to 2 DBs. The writes are independent and should run in parallel. Each DB has its own
connection limit, and a slow DB should slow down reading.

Replace **write** with a [FanOut](https://pkg.go.dev/github.com/cardinalby/go-conveyor#FanOut). Its work runs on
**pools**: steps with their own limit, like connection pools. An item:
1. adds tasks with `Schedule`. It never blocks.
2. enters the fan-out with `MoveTo`. Tasks start when their pools have free slots.
3. leaves with the next `MoveTo`. It waits for all the tasks.

```go
c := conveyor.New()
fetch := c.AddStage().SetLimit(3)
dbsWrite := c.AddFanOut().SetLimit(2)      // 2 items inside at a time
db1Write := dbsWrite.AddPool().SetLimit(2) // 2 tasks at a time, from any items
db2Write := dbsWrite.AddPool().SetLimit(3) // 3 tasks at a time, from any items
commit := c.AddStage()

c.Run(ctx, func(ctx context.Context) error {
    // (1) read a batch
    if err := fetch.MoveTo(ctx); err != nil {
        return err
    }
    // (2) fetch metadata

    if err := dbsWrite.Schedule(ctx,
        db1Write.NewTask(func(ctx context.Context) error {
            return writeDB1(ctx, batch)
        }),
        // 2 tasks: called with i = 0 and i = 1
        db2Write.NewTasks(2, func(ctx context.Context, i int) error {
            return writeDB2(ctx, batch.Part(i))
        }),
    ); err != nil {
        return err
    }
    // (3) enter: the tasks start; MoveTo doesn't wait for them
    if err := dbsWrite.MoveTo(ctx); err != nil {
        return err
    }

    // (4) leave: waits for all tasks, then enters commit
    if err := commit.MoveTo(ctx); err != nil {
        return err
    }
    // (5) commit offsets / ack messages
    return nil
})
```

### [★ Interactive Demo](https://cardinalby.github.io/go-conveyor/#%7B%22v%22%3A2%2C%22startDelayMs%22%3A1000%2C%22nodes%22%3A%5B%7B%22kind%22%3A%22fanout%22%2C%22name%22%3A%22dbsWrite%22%2C%22limit%22%3A2%2C%22queueSize%22%3A0%2C%22branches%22%3A%5B%7B%22kind%22%3A%22pool%22%2C%22name%22%3A%22db1Write%22%2C%22limit%22%3A1%2C%22delayMs%22%3A1700%2C%22tasksPerItem%22%3A1%7D%2C%7B%22kind%22%3A%22pool%22%2C%22name%22%3A%22db2Write%22%2C%22limit%22%3A2%2C%22delayMs%22%3A3150%2C%22tasksPerItem%22%3A1%7D%5D%7D%2C%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22commit%22%2C%22limit%22%3A1%2C%22queueSize%22%3A0%2C%22delayMs%22%3A1000%7D%5D%2C%22mode%22%3A%22run%22%2C%22showCode%22%3Afalse%2C%22showLegend%22%3Afalse%7D)
![FanOut stage](../res/readme/fanout.svg)

If **db1Write** is fast and **db2Write** is slow:
- Item 2 enters **dbsWrite** (limit 2) and gets its **db1Write** work done while **db2Write** still works on item 1.
- Item 2 still enters **commit** after item 1.

A `Task` is single-use. Pass any number of them to one `Schedule` call.

## Schedule before entry

Schedule before `MoveTo` when you know the tasks: they start as soon as the item enters. Schedule after `MoveTo`
only if you find the work inside the fan-out.

The next item can't enter the fan-out until this item has scheduled its first tasks. So keep the code between
`MoveTo` and the first `Schedule` short.

## Backpressure

Pools don't limit entry: an item enters if the fan-out has a free slot. By default, it keeps its **fetch** slot until
its first task starts. So if all its tasks wait for full pools, **fetch** stays busy and reading slows down.
`SetBackpressure` changes when the slot is released: see [Backpressure](../reference/backpressure.md).

## Task errors

A task error doesn't fail the item. Like `errgroup.WithContext`, it cancels the item's other tasks at this fan-out.
The `MoveTo` that leaves the fan-out returns it as a
[TaskError](https://pkg.go.dev/github.com/cardinalby/go-conveyor#TaskError). Then:
- return it: the item fails, and the conveyor shuts down (see [Shutdown](3_shutdown.md)), or
- handle it and go on, e.g. [send the message to a dead-letter queue](../patterns.md#send-a-bad-message-to-a-dead-letter-queue).

Details: [Errors](../reference/errors.md).

## Lanes: a branch with its own stages

Now the messages are updates to the same rows in DB 2, so DB 2 must apply them in message order. Each message needs 2
steps: enrich it with an HTTP call (6 at a time), then write it (1 at a time, in message order). Pool tasks finish in
any order, so they can't keep message order. Use a **lane**: a branch with its own stages.

```go
c := conveyor.New()
dbsWrite := c.AddFanOut().SetLimit(2)
db1Write := dbsWrite.AddPool().SetLimit(2)
messages := dbsWrite.AddLane()
enrich := messages.AddStage().SetLimit(6) // 6 HTTP calls at a time
db2Write := messages.AddStage()           // 1 write at a time, in message order
commit := c.AddStage()

c.Run(ctx, func(ctx context.Context) error {
    // ...
    if err := dbsWrite.Schedule(ctx,
        db1Write.NewTask(func(ctx context.Context) error {
            return writeDB1(ctx, batch)
        }),
        messages.NewTasks(len(batch), func(ctx context.Context, i int) error {
            // ctx belongs to the child item: use it for the lane's stages
            if err := enrich.MoveTo(ctx); err != nil {
                return err
            }
            meta, err := fetchMeta(ctx, batch[i])
            if err != nil {
                return err
            }
            if err := db2Write.MoveTo(ctx); err != nil {
                return err
            }
            return writeDB2(ctx, batch[i], meta)
        }),
    ); err != nil {
        return err
    }
    if err := dbsWrite.MoveTo(ctx); err != nil {
        return err
    }
    // waits for db1Write and for all messages
    if err := commit.MoveTo(ctx); err != nil {
        return err
    }
    // commit
    return nil
})
```

### [★ Interactive Demo](https://cardinalby.github.io/go-conveyor/#%7B%22v%22%3A2%2C%22startDelayMs%22%3A850%2C%22nodes%22%3A%5B%7B%22kind%22%3A%22fanout%22%2C%22name%22%3A%22dbsWrite%22%2C%22limit%22%3A2%2C%22queueSize%22%3A0%2C%22branches%22%3A%5B%7B%22kind%22%3A%22pool%22%2C%22name%22%3A%22db1Write%22%2C%22limit%22%3A2%2C%22delayMs%22%3A2100%2C%22tasksPerItem%22%3A1%7D%2C%7B%22kind%22%3A%22lane%22%2C%22name%22%3A%22messages%22%2C%22tasksPerItem%22%3A3%2C%22delayMs%22%3A50%2C%22nodes%22%3A%5B%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22enrich%22%2C%22limit%22%3A6%2C%22queueSize%22%3A0%2C%22delayMs%22%3A3150%7D%2C%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22db2Write%22%2C%22limit%22%3A1%2C%22queueSize%22%3A0%2C%22delayMs%22%3A1400%7D%5D%7D%5D%7D%2C%7B%22kind%22%3A%22stage%22%2C%22name%22%3A%22commit%22%2C%22limit%22%3A1%2C%22queueSize%22%3A0%2C%22delayMs%22%3A1150%7D%5D%2C%22mode%22%3A%22run%22%2C%22showCode%22%3Afalse%2C%22showLegend%22%3Afalse%7D)

- Each lane task runs as a **child item** with its own context. Using a lane stage with the item's context, or a
  conveyor node with a child's context, panics.
- A lane starts one child at a time and has no `SetLimit`. The code before the child's first `MoveTo` runs one child
  at a time; the parallelism comes from the lane's stages.
- Children enter each lane stage in order: older items first, then `Schedule` order, then index order. See
  [Ordering](../reference/ordering.md#lanes).
- A child error works like a pool task error.
- A child may `Schedule` more work on its lane's fan-out. A lane may have its own fan-outs.

| branch   | built with         | what it is                              | capacity                   |
|----------|--------------------|-----------------------------------------|----------------------------|
| **pool** | `FanOut.AddPool()` | one step: a task runs there and is done | `SetLimit(n)`: n at a time |
| **lane** | `FanOut.AddLane()` | own stages: each task travels them      | the limits of its stages   |

### Lane or pools?

The lane keeps message order, and order has a cost: an enriched message waits until the older messages enter
**db2Write**, and keeps its **enrich** slot meanwhile. Give **enrich** some spare slots.

Other shapes:
- Writes may wait for the whole batch: write the messages in order in a limit-1 stage after the fan-out. No lane is
  needed. The lane starts writing while later messages are still being enriched.
- Order doesn't matter: chain pools, so the first step frees its slot as soon as it is done:
  [Load, then compute](../patterns.md#load-then-compute-free-the-db-slot-early).

## More

[Patterns](../patterns.md) show more fan-out shapes: rounds of work, tasks that schedule follow-ups, a final step after
parallel tasks, weighted tasks, and leaving the fan-out without waiting for its tasks.

---

[⬅ Stages](1_stages.md) | [Shutdown ➡](3_shutdown.md)
