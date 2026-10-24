# Observability

To see which node of the pipeline is the bottleneck, ask the conveyor for a snapshot with
[Stats](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Conveyor.Stats). The conveyor never pushes metrics.

Name the nodes with `WithName` if you chart them. An unnamed node gets a positional name (`"stage 2"`,
`"fan-out 3.1"`) that changes when you insert a node in front of it.

```go
c := conveyor.New()
fetch := c.AddStage(conveyor.WithName("fetch")).SetLimit(3)
dbsWrite := c.AddFanOut(conveyor.WithName("dbsWrite")).SetLimit(2)
db1Write := dbsWrite.AddPool(conveyor.WithName("db1Write")).SetLimit(2)
db2Write := dbsWrite.AddPool(conveyor.WithName("db2Write")).SetLimit(3)
commit := c.AddStage(conveyor.WithName("commit")).SetQueueSize(2)

// ONE reader, on a timer
go func() {
    for range time.Tick(10 * time.Second) {
        s := c.Stats()
        metrics.Gauge("conveyor.items_in_flight", s.InFlight.Max)
        for _, u := range s.Units {
            node := u.Unit.String() // "fetch", "dbsWrite", "db1Write", ... or "start" for the read stage
            metrics.Gauge("conveyor.node.occupied", u.Occupied.Max, "node", node)
            metrics.Gauge("conveyor.node.limit", u.Limit, "node", node)
            metrics.Gauge("conveyor.node.queued", u.Queued.Max, "node", node)
        }
    }
}()
```

## Gauges are windows

`InFlight`, `LiveWorkers`, `Occupied` and `Queued` are `Gauge{Min, Max, Last}`: the range since the previous `Stats`
call, and the value now. A spike between two reads shows up in `Max`.

> ⚠️ Reading **resets** the windows. Use exactly one reader: two readers split the windows between them.

## What the numbers mean

| Field           | Meaning                                                                                                  |
|-----------------|----------------------------------------------------------------------------------------------------------|
| `InFlight`      | items in flight: one per running ItemProcessor call. Lane children are not counted.                      |
| `LiveWorkers`   | goroutines that run items. Compare with `InFlight` to see goroutine reuse.                               |
| `Units`         | one entry per node and per branch, in creation order. Index 0 is the read stage.                         |
| `Unit.Occupied` | items in a node, or tasks on a branch, in [weight](1_stages.md#weights-limit-by-size-not-by-count) units |
| `Unit.Limit`    | the node's limit, in the same units                                                                      |
| `Unit.Queued`   | what waits in front of the node: items in its waiting room, or work queued on a branch                   |

`Occupied` also counts slots that items keep after they moved on: with `Retain`, or while a fan-out holds the
previous stage (see [Backpressure](../reference/backpressure.md#slots-held-by-items-that-moved-on)). Field details:
[UnitStat](https://pkg.go.dev/github.com/cardinalby/go-conveyor#UnitStat).

## What to alert on

- `Occupied.Max >= Limit`: the node is saturated.
- `Queued` never returns to 0: the node is falling behind.

Give that node more capacity with `SetLimit` or `SetQueueSize`. Both work on a running conveyor.

If **fetch** stays saturated while **dbsWrite** has free slots, items wait for a full pool: the pool's `Queued`
shows which one.

---

[⬅ Shutdown](3_shutdown.md) | [Patterns ➡](../patterns.md)
