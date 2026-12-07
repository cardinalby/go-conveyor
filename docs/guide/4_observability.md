# Observability

To see which node of the pipeline is the bottleneck, give the conveyor an
[Observer](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Observer). The conveyor calls its hooks on every
change: an item enters or leaves a node, a task starts or ends, work starts or stops waiting.

Name the nodes with `WithName` if you chart them. An unnamed node gets a positional name (`"stage 2"`,
`"fan-out 3.1"`) that changes when you insert a node in front of it. The read stage is named `"start"`;
`WithStartingStageName` gives it another name.

```go
c := conveyor.New(conveyor.WithStartingStageName("read"), conveyor.WithObserver(conveyor.Observer{
    Occupied: func(e conveyor.OccupiedEvent) {
        node := e.Unit.String() // "read", "fetch", "dbsWrite", "db1Write", ...
        metrics.UpDownCounter("conveyor.node.occupied", e.Weight, "node", node)
        metrics.Histogram("conveyor.node.waited", e.Waited, "node", node)
    },
    Released: func(e conveyor.ReleasedEvent) {
        node := e.Unit.String()
        metrics.UpDownCounter("conveyor.node.occupied", -e.Weight, "node", node)
        if e.Err != nil {
            kind := "failed"
            if e.Cause != nil {
                kind = "canceled" // stopped by something else: another task failed, the item failed, a shutdown
            }
            metrics.Counter("conveyor.node.errors", 1, "node", node, "kind", kind)
            return
        }
        metrics.Histogram("conveyor.node.held", e.Held, "node", node)
        metrics.Histogram("conveyor.node.worked", e.Worked, "node", node)
    },
    Queued:   func(e conveyor.QueueEvent) { metrics.UpDownCounter("conveyor.node.queued", 1, "node", e.Unit.String()) },
    Dequeued: func(e conveyor.QueueEvent) { metrics.UpDownCounter("conveyor.node.queued", -1, "node", e.Unit.String()) },
    ItemDone: func(e conveyor.ItemDoneEvent) { metrics.Histogram("conveyor.item.duration", e.Duration) },
}))
fetch := c.AddStage(conveyor.WithName("fetch")).SetLimit(3)
dbsWrite := c.AddFanOut(conveyor.WithName("dbsWrite")).SetLimit(2)
db1Write := dbsWrite.AddPool(conveyor.WithName("db1Write")).SetLimit(2)
db2Write := dbsWrite.AddPool(conveyor.WithName("db2Write")).SetLimit(3)
commit := c.AddStage(conveyor.WithName("commit")).SetQueueSize(2)
```

Set only the hooks you need: a nil hook costs nothing. Pass `WithObserver` several times to add several observers.

## The events

| Hook             | When                                                    | Carries                                    |
|------------------|---------------------------------------------------------|--------------------------------------------|
| `ItemStarted`    | an item is created                                      | `InFlight`                                 |
| `ItemDone`       | an item completed, its `Defer` functions returned       | `InFlight`, `Duration`, `Err`              |
| `Occupied`       | an item enters a node, or a task starts on a branch     | `Unit`, `Weight`, `Occupied`, `Waited`     |
| `Released`       | that [weight](1_stages.md#weights-limit-by-size-not-by-count) is given back | `Unit`, `Weight`, `Occupied`, `Held`, `Worked`, `Err`, `Cause` |
| `Queued`         | an item steps into a waiting room, or work is queued on a branch | `Unit`, `Queued`                  |
| `Dequeued`       | it stops waiting: admitted, handed out, canceled        | `Unit`, `Queued`                           |
| `WorkersChanged` | a goroutine that runs items is started or exits         | `Delta`, `Live`                            |

- `InFlight` counts one per running ItemProcessor call. Lane children are not counted.
- `Unit` is the node's handle: compare it with `fetch`, `db1Write` or `c.StartingStage()`, or call `String()`.
- `Waited` is the time an item waited for the node in `MoveTo`, or the time a task stood in the branch's queue.
  It does not include the time `MoveTo` waited for the item's own fan-out tasks, and it is 0 for `TryMoveTo`.
- `Held` is the time the weight was kept. It includes slots that items keep after they moved on: with `Retain`, or
  while a fan-out holds the previous stage (see
  [Backpressure](../reference/backpressure.md#slots-held-by-items-that-moved-on)).
- `Worked` is the part of `Held` until the item began to move on: the node's own work. For a fan-out it includes the
  wait for the item's tasks there. The rest, `Held - Worked`, is the time the item kept the slot after its work: it
  waited for room in the next node, or a fan-out or `Retain` kept the slot. In the node where the item ended, and for
  a pool task, `Worked` equals `Held`.
- `Err` is set where the work ended: the item's outcome in the node it ended in, a task's error on its pool or lane.
  It is `nil` for a node the item moved on from. The example counts errors per node and leaves them out of the
  histograms: a timeout would make `Held` as long as the timeout.
- `Cause` is why the work's context was canceled, if it was when the work ended with `Err`: the `TaskError` of
  another task of the item, the item's error, or a `ShutdownError`. Then `Err` may only follow from the
  cancellation: if `db1Write` fails, a `db2Write` call cut mid-way returns some driver error, with `Cause` set. The
  example counts such errors as `canceled`, apart from the node's own failures. An error the item returns, also a
  `TaskError` from `Wait` or `MoveTo`, has no `Cause`: it counts as `failed` in the node the item ended in.

Field details: [OccupiedEvent](https://pkg.go.dev/github.com/cardinalby/go-conveyor#OccupiedEvent),
[QueueEvent](https://pkg.go.dev/github.com/cardinalby/go-conveyor#QueueEvent).

## Change and level

Every event carries the change (`Weight`, `Delta`, or one entry for a queue event) and the level right after it
(`Occupied`, `Queued`, `InFlight`, `Live`). Use the one that fits your metric:

- **Current value**: add the changes, as the example does. When `Run` returns, every sum is back at 0.
- **Peak**: keep the max of the levels.

```go
var fetchPeak atomic.Int64
// in the Occupied hook:
if e.Unit == fetch {
    for {
        peak := fetchPeak.Load()
        if int64(e.Occupied) <= peak || fetchPeak.CompareAndSwap(peak, int64(e.Occupied)) {
            break
        }
    }
}
```

Do not store the level as the current value: events of different goroutines can arrive out of order, so the last
level you got may not be the newest. The sum and the max are correct in any order.

## Rules for hooks

- Hooks run on the goroutine that caused the event, with no conveyor lock held. They may call the conveyor, e.g.
  `fetch.Limit()` or `fetch.SetLimit(n)`.
- Hooks are called from many goroutines at once: use atomics or a lock.
- Keep hooks fast. A slow hook works like slow code in that item or task: the items behind it wait as the order
  requires, the rest of the conveyor goes on. `ItemStarted` and the start of a worker are reported while the new
  item is still in the starting stage, so a slow hook there delays the next item.
- No event is lost, and all events are delivered before `Run` returns. So a hook that never returns keeps `Run`
  from returning.
- Do not panic in a hook, and do not call `runtime.Goexit` (`t.FailNow` and `t.Fatal` do). The other observers
  still get the event, but then the panic goes on. For an event caused by a call like `MoveTo` it reaches the
  caller. Many events (`ItemStarted`, `ItemDone`, the events of pool tasks, releases when an item completes) are
  delivered on the conveyor's own goroutines, and a panic there ends the program.

## What to alert on

- `Occupied >= Limit()`: the node is saturated. `Worked` tells why:
  - `Worked` close to `Held`: the node's own work is slow. This node is the bottleneck.
  - `Worked` much less than `Held`: its items wait for a later node. Look further down the pipeline.
- The queued sum never returns to 0, or `Waited` grows: the node is falling behind.

The part of a node's capacity its own work uses is the sum of `Worked` over a period, divided by `Limit()` × the
period.

Give the bottleneck node more capacity with `SetLimit` or `SetQueueSize`. Both work on a running conveyor.

If **fetch** is saturated with a low `Worked` while **dbsWrite** has free slots, items wait for a full pool: by
default a fan-out keeps the **fetch** slot until the item's first task starts. The pool's queued sum shows which
pool is full.

---

[⬅ Shutdown](3_shutdown.md) | [Patterns ➡](../patterns.md)
