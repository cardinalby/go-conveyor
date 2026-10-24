# Ordering

Which item or task goes first. You don't need these rules to start; read them when the order surprises you.

## Items

- Items are created one at a time, in order. Each node admits them in this order: an item enters a node only after
  the item ahead of it has entered this node or a later one, or has completed.
- An item may skip nodes, but it never passes the item ahead of it.
- With `SetLimit(n > 1)` items run the node's code at the same time and finish it in any order. The next node admits
  them in order again.
- A waiting room is FIFO in item order. `TryMoveTo` never passes an item waiting there.
- With weights, an item that doesn't fit waits, and the items behind it wait too, also if they would fit.
- A failed or aborted item cancels all younger items, so none of them enters a node it didn't enter
  (see [Shutdown](../guide/3_shutdown.md)).

## Fan-out entry

An item inside a fan-out keeps the next item out until its first tasks are scheduled: at entry if it scheduled before
`MoveTo`, else at its first `Schedule`, or when it leaves or calls `Retain`. Meanwhile the next item may wait in the
fan-out's waiting room. This keeps each branch in item order: a younger item can't queue work before an older one.

- Keep the code between `MoveTo` and the first `Schedule` short, or schedule before `MoveTo`.
- `Schedule` with no tasks also lets the next item in. `Wait` doesn't.

## Branches

> On a branch, a free slot never goes to a younger item's work while an older item has work queued there.
> Running work is never stopped.

- An item's work is queued after the queued work of the same item and of older items, ahead of younger items' work.
- Within one item: `Schedule` order, then argument order, then index order in `NewTasks`.
- Later rounds and follow-ups are queued ahead of younger items' queued work too. But a younger item's task that
  already runs keeps running. Only an unbroken chain of follow-ups on a limit-1 pool keeps strict item order there.
- With weights, the first queued task waits until it fits, and the work behind it waits too.
- Tasks on a pool finish in any order. The next node puts the items in order again.

### Starvation

If an older item's task on a limit-1 pool always schedules one more task on the same pool before it returns, a
younger item's queued task doesn't run until the chain ends. Bound such chains, or give the pool more than one slot.

## Lanes

Each piece of lane work runs as a child item. The lane creates children one at a time, in this order:
1. older item first,
2. then `Schedule` order, and the order of the tasks in one call,
3. then index order in `NewTasks`.

For `Schedule(ctx, messages.NewTask(A), messages.NewTasks(2, B))` from item 1 and
`Schedule(ctx, messages.NewTasks(2, C))` from item 2, every lane stage admits the children in the order
`A, B0, B1, C0, C1`.

Lane stages admit children strictly in creation order, like conveyor stages admit items. A stage's limit says how many
children may be inside, never who goes next. So a child that is done with a step waits until the older children enter
the next stage, and keeps its current slot meanwhile.

For example, a lane has stages **load** (limit 2) → **calc**. Child 1 loads for 300 ms, child 2 for 20 ms. Child 2
keeps its **load** slot until child 1 enters **calc**, and the next child can't start loading. If the next step doesn't
need order, use two pools: [Load, then compute](../patterns.md#load-then-compute-free-the-db-slot-early).

A child holds the lane's entrance until its first `MoveTo` (on a lane without stages, until it completes). Work that
an item adds later — a second round, or a follow-up from a child that has moved on — is queued ahead of younger
items' queued work, but a younger item's child that already exists keeps its place.

---

[⬅ Patterns](../patterns.md) | [Backpressure ➡](backpressure.md)
