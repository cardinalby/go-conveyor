# Observability

Observability is **pull-based**: the conveyor never pushes metrics and takes no callbacks. You ask it for a snapshot
with [Stats](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Conveyor.Stats), from any goroutine, at any time.
Outside a run — before the first one, or after one returns — it reports the zero value.

Name your nodes with `WithName` if you're going to chart them: an unnamed node gets a positional name
(`"stage 2"`, `"fan-out 3.1"`) which moves when you insert something in front of it.

```go
c := conveyor.New()
write := c.AddStage(conveyor.WithName("write")).SetQueueSize(2)
dbs := c.AddFanOut(conveyor.WithName("dbs")).SetLimit(2)
db1 := dbs.AddPool(conveyor.WithName("db1")).SetLimit(2)
db2 := dbs.AddPool(conveyor.WithName("db2")).SetLimit(3)
commit := c.AddStage(conveyor.WithName("commit"))

// ONE reader, on a timer (see the warning below)
go func() {
    for range time.Tick(10 * time.Second) {
        s := c.Stats()
        metrics.Gauge("conveyor.items_in_flight", s.InFlight.Max)
        metrics.Gauge("conveyor.workers", s.LiveWorkers.Max)
        for _, u := range s.Units {
            node := u.Unit.String() // "write", "dbs", "db1", ... — or "start" for the implicit read stage
            metrics.Gauge("conveyor.node.occupied", u.Occupied.Max, "node", node)
            metrics.Gauge("conveyor.node.limit", u.Limit, "node", node)
            metrics.Gauge("conveyor.node.queued", u.Queued.Max, "node", node)
        }
    }
}()
```

## The gauges are windows, not point samples

`InFlight`, `LiveWorkers`, `Occupied` and `Queued` are `Gauge{Min, Max, Last}`: the range the quantity reached
**since the previous `Stats` call**, plus its value at this one. A spike between two scrapes shows up in `Max` instead
of being missed, which is what you want from a 10-second timer watching a pipeline that moves in milliseconds.

> ⚠️ Reading **resets** the windows, so `Stats` assumes a **single consumer**. Two readers split the window between
> them and both see nonsense. Wire exactly one.

## What each number means

| Field         | Meaning                                                                                                                                                                                                                                                                        |
|---------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `InFlight`    | live items — one per running `ItemProcessor` call, including one sitting at the implicit read stage. Child items of a lane's work are **not** counted; their work shows up as branch occupancy instead, so this stays bounded by your own nodes however wide an item fans out. |
| `LiveWorkers` | goroutines in the pool driving those items (branch workers are not counted). Compare with `InFlight` to see the pool being reused.                                                                                                                                             |
| `Units`       | one entry per node **and per branch** (pool or lane), in creation order; index 0 is the implicit read stage. Match an entry back to what you built by `==` on `u.Unit` or by its name.                                                                                         |

And per node, in `UnitStat`:

| Field      | Meaning                                                                                                                                                                                |
|------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `Occupied` | items running a stage's code / items inside a fan-out (entered and not yet moved on) / pieces of a branch's work in flight (for a lane: children at its entrance). Also a slot kept by an item that has moved on: a `Retain` not released yet, a `RetainFor` in flight, or the previous stage's slot an item already inside a `Balanced` or `Strict` fan-out still holds (see below). In **weight units**: an item or task counts 1 unless it was given a `WithWeight`; an entry heavier than the limit, admitted alone, shows `Occupied` above `Limit`. |
| `Limit`    | that node's capacity, in the same units — the denominator. It travels with `Occupied` because 3 is saturated at limit 3 and idle at limit 300, and the two are read under one lock, so they always agree. |
| `Queued`   | what is piled up **in front of** the node: items in a stage's or fan-out's waiting room, or — for a branch — collections of work not yet fully handed out (one per `Schedule` call after entry that touched the branch; all calls before entry form one). |

`Queued` needs no capacity to interpret: any queueing at all means that node is not keeping up with its input, which
is why the configured waiting-room size is not reported here. Read it back from the handle (`Stage.QueueSize` /
`FanOut.QueueSize`) if a dashboard wants the denominator. A branch's backlog has no size of its own: an item inside
the fan-out may have several collections queued on one branch (a later round, follow-ups scheduled by its tasks), so
the backlog is not bounded by the fan-out's limit either. Running work is never counted there — a collection leaves
the backlog as soon as its last callback has been handed out.

## Slots held by items that moved on

Some slots belong to an item that is already in a later node:

- a `Retain` (on a stage, the starting stage or a lane) keeps its node's slot until `release` is called; a `RetainFor`
  or a `FanOut.Retain` keeps it until the work is done;
- under `BackpressureBalanced` or `BackpressureStrict` an item inside a fan-out keeps the previous stage's slot (or
  its waiting-room slot, counted in that node's `Queued`) until its initial batch has started
  (see [SetBackpressure](4_fan-out.md#setbackpressure-when-the-previous-stage-is-released)).

Both show up as ordinary `Occupied` (or `Queued`) of the earlier node, and
[DebugUnitOccupants](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Conveyor.DebugUnitOccupants) lists the item
under both nodes. A `read` stage that stays saturated while `dbsWrite` has room is the sign of items waiting for a
full pool; the pool's `Queued` names it. Held slots are not reported as a separate figure.

Work prepared with `Schedule` before entering a fan-out is not shown anywhere: it is neither occupancy nor backlog
until the item enters.

So the two signals worth alerting on are `Occupied.Max >= Limit` (saturated; a lone entry heavier than the limit
goes above it) and a `Queued` that never returns to zero (falling behind) — and the node they point at is the one to
give more capacity, with `SetLimit` or `SetQueueSize`, both of which take effect on a running conveyor. With
`WithWeight` a node can also block below its limit (limit 4, weight 3 inside, the next entry of weight 2 waits); that
shows as `Queued` in its waiting room, or as a busy previous node.

---

| Prev                                              | Next                             |
|---------------------------------------------------|----------------------------------|
| [⬅ Conditional MoveTo](6_conditional-move-to.md) | [Benchmarks ➡](8_benchmarks.md) |
