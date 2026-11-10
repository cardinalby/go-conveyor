# Backpressure

## Stages

An item that can't enter the next node keeps its current slot. So a full node blocks the node before it, and so on
back to the read stage: no new items are created until the read stage is free. A waiting room (`SetQueueSize`) lets
an item release its slot while it waits.

## Fan-out: SetBackpressure

An item enters a fan-out when the fan-out has a free item slot (`SetLimit`). Pool capacity never limits entry.
[SetBackpressure](https://pkg.go.dev/github.com/cardinalby/go-conveyor#FanOut.SetBackpressure) decides when the item
releases its previous slot: the previous node's slot, or its place in the fan-out's waiting room.

```go
dbsWrite := c.AddFanOut().SetLimit(100).SetBackpressure(conveyor.BackpressureStrict)
```

The modes look at the item's **initial batch**: all work scheduled before `MoveTo`, or the first `Schedule` after
`MoveTo` if nothing was scheduled before. Later work never delays the release. An empty initial batch releases the slot
at once.

| Mode                             | The previous slot is released when                                  |
|----------------------------------|---------------------------------------------------------------------|
| `BackpressureBuffered`           | the item enters the fan-out                                         |
| `BackpressureBalanced` (default) | the first task of the initial batch starts, on any branch           |
| `BackpressureStrict`             | each branch of the initial batch has started a task, or has no work |

With the [guide](../guide/2_fan-out.md) pipeline, when **db1Write** is fast and **db2Write** is full:
- **Buffered**: items pile up inside **dbsWrite** up to its limit. Item N waiting for **db2Write** doesn't stop item
  N+1 from getting its **db1Write** work done. **fetch** feels the pressure only when **dbsWrite** is full. Most
  lookahead and better pool use, but more memory.
- **Balanced**: an item whose initial tasks all wait for full pools keeps **fetch** busy. Once one task starts, it
  releases **fetch**.
- **Strict**: an item keeps **fetch** busy while any branch of its initial batch has no started task. Fewest items in
  flight and less memory, but worse pool use. A younger item whose work can start may still enter and run ahead on
  the branches; **commit** order is the same.

`SetBackpressure` works on a running conveyor: it applies to items that enter after the call.

Leaving the fan-out or `FanOut.Retain` doesn't release the previous slot earlier than the mode allows.

## Slots held by items that moved on

Some slots belong to an item that is already in a later node:
- `Retain` on a stage, the read stage or a lane keeps the slot until `release` is called. `RetainFor` and
  `FanOut.Retain` keep it until the work is done.
- Under `Balanced` or `Strict` an item inside a fan-out keeps the previous node's slot until its initial batch starts.
  If it came from the fan-out's waiting room, it keeps that place instead, counted as queued.

Both show up as occupancy (or queue) events of the earlier node in the [Observer](../guide/4_observability.md), and
[DebugUnitOccupants](https://pkg.go.dev/github.com/cardinalby/go-conveyor#Conveyor.DebugUnitOccupants) lists the item
in both nodes.

To slow down reading before a node is full, build your own strategy on `Observer` events and runtime limits
(see [Design FAQ](../design_faq.md#q3-backpressure)).

---

[⬅ Ordering](ordering.md) | [Errors ➡](errors.md)
