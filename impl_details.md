# Implementation details

Internal design notes for maintainers of the package. The public contract is in the package docs
(`conveyor.go`, `stage.go`, `fanout.go`, `branch.go`, `task_group.go`) and the README; this document describes how the
runtime behind them is built and which invariants it rests on.

## 1. The core idea: one capacity primitive

Everything the user builds is made of **units**. A unit is a counted set of **slots**. Taking a slot is the only
way to be somewhere in the conveyor, and an item (or a piece of a branch's work) always holds at least one slot from the
moment it is created until it finishes. That is the invariant the whole design rests on: **no state without a
token**.

Moving is "take the next slot, then let go of the old one". Ordering, backpressure, deadlock-freedom and the bound
on how many items are alive all follow from that.

| node / thing built     | units it owns                        | what a slot means                          |
|------------------------|--------------------------------------|--------------------------------------------|
| Conveyor (root series) | 1 start unit                         | an item that exists but has not moved yet  |
| Stage                  | 1 work unit                          | an item running the stage's code           |
| FanOut                 | 1 node unit                          | an item inside the fan-out                 |
| Pool                   | 1 start unit (of an empty series)    | a task running                             |
| Lane                   | 1 start unit (of the lane's series)  | a child item that has not moved on yet     |

A **branch** is a `Pool` or a `Lane` — the two kinds of thing a fan-out fans out to. They share one implementation
(`branch`) and one unit apiece; the only difference is whether the work runs as child items. `AddPool` and `AddLane`
are the *same* call, differing only in the interface handed back (`branch.isLane` checks it). A `Lane` left without nodes is
legal: its work still runs as child items, each one running and finishing in the entrance, like a root item of a
conveyor with no nodes (and pinned at concurrency 1 since `Lane` has no `SetLimit`).

A unit has two capacities:

- `limit` — how much weight may be *in* the node (running its code, or inside the fan-out);
- `queueSize` — how many more items may wait in front of it, having already released the previous node.

**Weight.** An entry takes `w` slots at once, not one: `WithWeight` on a `MoveTo` / `TryMoveTo` call (the item's
weight in that node) or on a task constructor (each callback's weight on its branch; stored on the `taskSource`, so
the scheduler knows it before pulling). The default is 1 everywhere, and the start gates (the conveyor's, a lane's)
always take 1 per item or child. Occupancy stores the **real** weight, never `min(w, limit)`: with a clamp, a later
`SetLimit` raise would let other entries overbook the node. All `w` slots are freed together (`freeUnit` frees the
whole count; pool work gives back the `grabbed.weight` it took), so every place that reads `item.occupied[k]` as a
flag (`> 0`: "the item holds this unit") stays correct, `OccupiedEvent.Occupied` simply counts in weight units, and
`DebugUnitOccupants.InBody` reports one `Occupant` per holding item with that aggregate (never one entry per unit
of weight: with a byte budget that would be millions of entries built under `run.mu`).

The waiting room is **not** a unit of its own: it is queued slots counted separately (`run.queued`) and held at the
node's reserved lower rank. That is what makes `queueSize` a plain atomic dial no item's journey depends on the
existence of, and so changeable on a live conveyor.

## 2. Topology

The whole topology is one recursive shape:

```
series = a start gate (one unit) + an ordered list of nodes
node   = a Stage, or a FanOut (a group of branches)
branch = a series again — empty of nodes for a Pool, populated for a Lane
```

The conveyor itself is the root series; its start gate is the implicit start stage that paces item creation. A branch
is a series whose start gate is the branch's own unit. "Sub-conveyor" is not a separate concept — it is just a `Lane`,
i.e. a branch given nodes of its own. A lane's unit keeps the default limit of 1, so it paces child creation exactly
as the conveyor's start paces items; a pool's is the dial `SetLimit` turns.

Three numbers describe a node:

- **`index`** — unique across the conveyor, assigned in creation order (`conveyor.newUnit`). Indexes the per-run
  arrays (`occupancy`, `queued`, `taskQueues`) and the per-item arrays (`occupied`, `entered`, `body`). The implicit
  start stage is always index 0.
- **`rank`** — position within its series (scope). Assigned at `finalize`, and only ever compared between units of
  the same scope. Drives ordering and release.
- **`ord`** — 1-based position among the nodes of its series, assigned at creation. Used only for the positional
  name of an unnamed node, so that name does not move when ranks do.

**Every node reserves two consecutive ranks:** its waiting room takes the lower one (`unit.queueRank() == rank-1`)
and the node itself the upper one. The pair is reserved whether or not a queue exists, so a queue added later slots
into a rank that was always its own and nothing is renumbered — which is what lets `SetQueueSize` run on a live
conveyor. The two ranks are also what keep a queue honest: an item waiting in front of a node publishes the lower
rank, so the ordering gate still holds the item behind it out of the node, and a `TryMoveTo` cannot take a slot
from under it. A fan-out uses the same lower rank a second time: an item admitted to the node publishes only the
waiting room's rank until its first `Schedule` (see §5).

`conveyor.finalize` walks every series once, assigns scopes and ranks (start gate = rank 0, then `+2` per node),
caches `scopeUnits` for the release path, and freezes the topology. It runs under `runMu` from `tryRun` on the
first `Run`, and idempotently from `newRun`.

## 3. Per-run state

`conveyor` (the unexported implementation behind the `Conveyor` interface) is immutable topology shared across
`Run` invocations — except the two atomic capacities and a fan-out node's atomic backpressure mode. All mutable
state lives on `run`, allocated fresh per `Run`, so nothing leaks between invocations. `conveyor.currentRun` is an
atomic pointer to the active run (nil outside a run); it backs `DebugUnitOccupants` and lets `SetLimit` / `SetQueueSize` /
`SetBackpressure` reach a live run.

Everything below `run.mu` is guarded by it:

- `occupancy[]`, `queued[]` — per unit index;
- `taskQueues[]` — per-branch queue of `*taskCollection`, ordered by item age and then submission (§7);
- `scopes[]` — the in-flight item list of each scope (0 = the root series, one per branch);
- `inFlight`, `liveWorkers` — plain counters;
- `events` — the Observer events of the current lock hold (§12);
- the pool bookkeeping (`idle`, `spawning`, `stopCreating`, `nextItemNo`, `nextSeq`);
- the shutdown state (`trigger`, `shutdownErr`, `drainErr`).

`run.cond` is **broadcast, never signaled**, on every mutation: waiters block on different conditions, so a
targeted wake is not possible and all of them must re-check. `waitUntil` is the single blocking helper — it checks
the cancellation cause of the call context **and of the item's own context** first (`item.cancelCause`, §10), then
the predicate, and arranges a broadcast on either cancellation via `context.AfterFunc` (a `sync.Cond` does not wake
on cancellation; a second watcher is installed only when the call context's `Done` differs from the item's). On a
nil return the caller still holds the lock and the predicate is true, so it may mutate before releasing.

## 4. Items

An `item` is one journey through a series. Both kinds are items:

- a **root item** — one `ItemProcessor` call, moving through the conveyor's own nodes (scope 0). It owns a context
  derived from `run.itemsCtx` and its own `cancel`.
- a **child item** — one piece of a `Lane`'s work, moving through its interior nodes (the lane's scope).
  It inherits its parent's item number, its context derives from the context of the body that created it
  (`taskGroup.ctx`), it owns no `cancel` (its failure cancels that body instead, `itemFailed`), and it reports its
  outcome to the task group that created it (`parentGroup`).

Two numbers identify an item. `no` is the conveyor item it belongs to (a child inherits its parent's) and is exposed
to the user; it is never used for ordering. `seq` is the creation order over all scopes of the run; it is used for
one thing only — placing a collection in a branch queue relative to other items' queued work (§7). `no` cannot serve
there because a lane's children all share their parent's number.

Position is tracked by two ranks per item:

- **`reachedRank`** — the highest rank the item has actually occupied. It says where the item *is*.
- **`maxRank`** — the highest rank it has *published*. It says what the items behind it are allowed to see.

They differ only between a fan-out's admission and the item's initial batch there (the activation of prepared work,
else its first `Schedule`, or its leave, or `Retain`): an item admitted to a fan-out has reached the node, but must not
open the gate for the next item until its first work is on the branches (see §5).

`item.holds` is the list of releases deferred by admissions to `Balanced` / `Strict` fan-outs, one `upstreamHold`
per admission still pending (§6, "a token that follows the work"). Several can be live at once: a retained body keeps
its hold while the item enters the next fan-out, whose admission opens another. It is ownership state, like
`occupied`, and is separate from the two ranks: an item may hold its previous node's slot while having published the
fan-out's rank.

`item.dormant` is the work the item prepared with `Schedule` for fan-outs of its own scope it has not entered yet,
keyed by unit index (`dormantWork`: the claimed tasks in submission order; nil while nothing is prepared). It holds
no slot, stands in no queue, and no source of it is pulled before entry (§7, "Dormant work").

### Body state

For every fan-out an item has entered it records a **body state** (`item.body[k]`, by unit index) and, while the
state is `open`, the body itself in `item.pending` — the task group that holds the work the item has outstanding there:

| state          | meaning                                                  | set by                                                    |
|----------------|----------------------------------------------------------|-----------------------------------------------------------|
| `bodyNone`     | never entered                                            | initial                                                   |
| `bodyOpen`     | inside; the item's own path may add work                 | `newBody` at admission (`MoveTo` / `TryMoveTo`)           |
| `bodyClosed`   | joined: the item left, tried to leave, or its processor returned | `closeBody` (leave idle check, `tryEnterUnit`), `completeItem` |
| `bodyRetained` | handed to the caller as a task group                           | `FanOut.Retain`                                           |

`closed` and `retained` are terminal for the item's own path: `Schedule` and `Wait` there panic (`errBodyClosed`,
`errWorkRetained`), `Retain` panics `errNothingToRetain`. `bodyNone` is not terminal: `Schedule` there prepares work
for the entry (`run.prepare`), unless the fan-out's rank is below `reachedRank` — passed, `errWrongEnterOrder`. The
state is independent of occupancy — an item may still occupy the node with a closed body (a failed leave, §5) or a
retained one (the task group holds the slot), or may have moved on — which is what gives stable diagnostics. `item.sealBody` is the one transition out of `open`: it clears `pending`,
records the new state and seals the task group (§8).

Each scope keeps its in-flight items in a doubly-linked list in creation order (`scopeList`). That gives an O(1)
ordering gate — each item checks only `it.prev` — and ordered iteration for the shutdown cascade. Item numbers are
*not* used for any ordering decision.

## 5. Admission and ordering

Three checks, deliberately separate:

- **`checkEnterOrder`** — permanent misuse, panics: moving backward (`target.rank < it.reachedRank`) or re-entering
  a node (`it.entered[target.index]`). Compared against the node's own rank, never its waiting room's.
- **`canEnter`** — transient: room for the entry's weight (`unitHasRoom`) **and** ordering
  (`it.prev == nil || it.prev.maxRank >= u.rank`). Pool capacity is never part of it: a fan-out's backpressure mode
  decides what the item keeps holding after entering (§6), not whether it enters, so the item limit bounds the items
  inside under every mode.
- **`canEnterQueue`** — the same two questions asked of the waiting room: room in `queued[]` versus `queueSize`,
  and `it.prev.maxRank >= u.queueRank()`.

**One admission rule everywhere** (`unitHasRoom(j, w)`): a unit has room for weight `w` when
`occ == 0 || w <= limit - occ` (the difference rather than `occ + w <= limit`: `occ >= 0` and `limit >= 1`, so it
cannot overflow, while the sum wraps for a weight near `math.MaxInt` and would admit on top of it). For `w == 1`
that is exactly `occ < limit`. The `occ == 0` clause is what admits an
entry heavier than the limit, alone: without it a weight above the limit could never start, and — the case that
matters even when nobody uses weights above limits on purpose — a `SetLimit` lowered under a queued weight would
strand it forever. The start stage always passes 1 (`acquireItem`); a lane child is admitted through `grabNext`
with its task's weight, and with the entrance's limit of 1 the rule reduces to "empty" for any weight, which is
what it always was.

A weighted `enterUnit` waits with `canEnter(it, target, w) || canEnterQueue(it, target)`: the waiting room counts
**items** (a waiting item uses none of the node's resource), so stepping aside never depends on `w`. The weight is
the call's: a retry from the waiting room may bring another, and the one that is finally admitted is the one
charged (`takeUnit(it, u, publish, w)` → `occupy`). `tryEnterUnit` asks `canEnter` with `w` once, so a non-waiting
entry with a weight enters only if that weight fits right now.

**`DynamicWeight`** is a weight read at every admission check instead of once at the call (`moveConfig.load`).
`enterUnit` keeps the weight of its last check; `waitUntil` returns with `mu` held since the check that passed, so
`takeUnit` charges exactly that weight, and `fix` writes it back and marks the object entered. A `Set` between the
check and the take is therefore treated as one after the entry — no run state changed in between, so the two cannot
be told apart. `Set` runs under the object's own mutex, never under `run.mu`, so a reader that calls it per message
does not contend with the run. Only a lower weight can admit a waiting move, so only that broadcasts, to the run the
move bound for the duration of the call (`attach` / `detach`). Lock order is `run.mu` → `DynamicWeight.mu`; `Set`
releases its mutex before it takes `run.mu`. The weight is frozen at entry on purpose: re-weighing an item inside a
node would need a second `Occupied` event per entry and would let an item grow past the limit without waiting. One
object serves one entry (`errWeightReused`), which keeps that option open.

`enterUnit` is the blocking move:

1. `joinPending` — if the item is in a fan-out with an open body, wait for that body to go **idle** (nothing queued,
   nothing running), then close it (`closeBody`: seal, set `joined`, state `closed`), returning the body's outcome:
   nil, its `TaskError`, or an abort. This precedes even the step into the waiting room, since stepping aside would
   release the fan-out's slot while its work still runs. A task error does not cancel the item, so the wait ends
   only on idle or on a cancellation of the item or the call context. On a cancellation wake-up: a busy body returns
   the cause and stays open, not joined (completion accounts for it); an idle body is closed and joined, and its own
   error, if any, wins over the cause. A leave never returns nil for a canceled item.
2. Unless the item already stands in the target's waiting room (`it.queuedAt == target.index`, a retry after a
   failed move), wait for `canEnter || canEnterQueue`. One wait with two ways forward, rather than a decision up
   front about which to wait for: an item walks straight into a free node and never touches the waiting room, and
   because both are re-tested on every wake-up, a waiting room created or enlarged while an item is already waiting
   takes effect for that item at once.
3. Re-check under the same lock hold: `canEnter` wins (`takeUnit`); else if `canEnterQueue` still holds, `takeQueue`
   (take a queued slot, publish the *queue* rank, release everything held behind), then wait for `canEnter`. If
   neither holds any more — a dial moved between the predicate and the choice — wait again rather than step into a
   room with no space. The dials are stored under `mu` while a run is live (`storeDial`, `setLimit`), so this is a
   backstop.
4. `takeUnit`: `occupy`, then — for a `Balanced` / `Strict` node (`unit.holdsUpstream`) — `newHold` records the
   token the release below would give up (§6), then `releaseBelow(u.rank)` (which skips that token) + broadcast.
   The mode is read once, under the same lock hold as the `canEnter` check, so one admission sees one mode.
5. For a fan-out, still in the same lock hold: `newBody`, then `activateDormant` submits the prepared work, if any,
   as the initial batch (§7). The rank is therefore published before the item behind can pass the gate.

A move that fails after step 1 (the body's `TaskError`, a deadline on the call context, shutdown) leaves the body
**closed** and the item in one of two places: still inside the fan-out holding its slot, or standing in the target's waiting room with
the fan-out already released. Both are legal starting points for a later move. The `queuedAt` guard in step 2 is what
makes a retry to the same node resume waiting instead of taking a second queued slot.

**Publishing.** `publish` controls whether taking the target raises `maxRank` to the node's rank. A stage publishes
immediately. A fan-out passes `false`: `occupy` then publishes the **waiting room's** rank (`rank - 1`), which lets
the item behind step aside into the fan-out's waiting room and release its previous node, while still holding it out
of the node itself. The node's own rank is published by whichever comes first: the activation of prepared work at
admission, the item's first `Schedule` through its own path (`addToBody`, also with zero tasks), `Retain`, or the
leave (entering the next node or its waiting room publishes a higher rank anyway). This is the **door**, and it is what keeps each branch's work in item order: the
younger item cannot queue anything before the older one has queued its first work. Stepping into a waiting room
always publishes its rank, whatever `publish` says.

`tryEnterUnit` is the non-waiting variant, and its checks run in this order: an item whose body is **busy** is
declined, untouched (it may not leave yet, and waiting is what this variant promises not to do); an item that cannot
enter (`canEnter` false) is declined, untouched — the body stays open and the item may keep scheduling; otherwise the
idle body is closed and the target taken, in one lock hold, so a declined attempt never leaves the item inside with
no body to add to; a declined attempt at a fan-out leaves prepared work dormant and untouched. It **bypasses the
waiting room** on purpose: stepping into it would admit the item — releasing the
previous node, spending its once-per-node entry — and then leave it blocked with no way back, which is the opposite
of what a non-waiting entry promises. Bypassing does not let it jump an item already waiting there: that item
published only the lower rank, so the ordering gate refuses. The preamble (`actingItem` with `checkCancel`) declines
a canceled item first, judged by both contexts (§10). A body with an error does not cancel the item, so an idle failed
body is closed and joined here like any idle body, and the attempt returns `(false, TaskError)`: the item stays in
the fan-out with its body closed.

**Caller contract the O(1) gate relies on:** an admission caller must hold `mu` continuously from the `canEnter`
check through the `occupy` mutation, and must pass the ordering part before mutating. Letting a later item advance
past an earlier one would break the "`maxRank` is non-increasing with item age among the items of a scope"
invariant, and with it the correctness of checking only `it.prev`.

## 6. Release

`releaseBelow(it, beforeRank)` frees every slot the item holds in units **of its own scope** with rank strictly
below `beforeRank`, skipping a unit whose slot a live task group or an unreleased `Retain` is holding (`item.isRetaining`) or a live hold
protects (`item.holdsUnit`). It first drops the dormant work prepared for fan-outs below `beforeRank` (`dropDormant`): the
item has passed them without entering. A queued slot is
released by the same rank rule, which is what makes the waiting room disappear the moment the item is admitted: the
node's rank is one above its waiting room's, so the ordinary `releaseBelow` inside `takeUnit` performs the swap.

An item waits in one place at a time. `takeQueue` first gives back a queued slot the item may still hold in front of
an *earlier* node (left there by a failed move, then a move to a later node's waiting room); without that the slot
leaked for the rest of the run. `finishItem` gives back a queued slot too, for an item canceled while waiting.

`freeUnit` releases all of the item's slots in one unit and, for a branch's start gate, `pump`s the branch — the next
queued piece of work may start now.

`finishItem` sweeps **every** unit of the conveyor, not just its own scope's, because an item can hold a slot
outside its scope: a pool's work cannot travel, so its slot is charged to the scheduling
item, which lives in the parent scope. By then `completeItem` has already joined all the item's task groups, so those
slots are gone — the wider sweep is a backstop that keeps "no slot outlives its item" true of the function itself
rather than of the order its callers run in. It also clears `item.holds` first, giving back held queued tokens; a held
unit is one of the slots the sweep frees.

### A token that follows the work: the upstream hold

`Retain`, `RetainFor` and `FanOut.Retain` keep a slot for work that runs *after* the item has moved on. `Balanced` and
`Strict` backpressure (`FanOut.SetBackpressure`) need the mirror image: a slot kept for work that has not *started*
yet. An item admitted under either mode keeps the token it would have released on entering the fan-out until its
initial batch has made the mode's progress, so an item whose work waits for a saturated pool keeps pushing back on
the stage before it, while younger items whose work can start pass it on the branches (the door and the next node's
ordering gate are unchanged). `Buffered` opens no hold.

**The hold** (`upstreamHold`) is the deferred release, recorded by `newHold` in `takeUnit` and appended to
`item.holds`. `newBody` attaches it to the body's task group (`taskGroup.hold`, matched by `hold.at == f.node`), so
`addToBody` and `branchStarted` find it without going through the item, and a retained body keeps its own hold when
the item acquires another at a later fan-out. It snapshots the mode (`hold.mode`) and protects exactly one token:

- `queued` — the item's queued slot, when the item was admitted from the fan-out's waiting room (`takeQueue`
  released the previous node already). `newHold` takes the count over from `item.queuedAt` (reset to -1), so a
  later `takeQueue` cannot give it back; `dischargeHold` returns it;
- else `unit` — the highest-rank unit below the fan-out the item occupies (whether or not a `Retain` task group or an
  earlier hold has it too; such a slot is freed only when all have ended): the previous stage, or the start gate
  (the conveyor's for a root item, the lane's for a child), which is what throttles item or child creation while the
  hold lasts; `-1` when the item had nothing behind it.

It is a kind of ownership **separate from `taskGroup.retainUnit`**. `releaseBelow` skips a held unit (`item.holdsUnit`)
the same way it skips a retained one, so the sweep an unrelated `Retain` completion triggers (`releaseRetained` →
`releaseBelow`) cannot free it. `takeUnit` still runs `releaseBelow` after creating the hold: anything else the item
held behind it is released as usual.

**Discharge** (`dischargeHold`) is the single funnel: mark done, remove from `item.holds`, give back a held queued
token, then `releaseBelow(it, it.reachedRank)` — the ordinary rule, now no longer skipping the unit — unless the
item is already finished. The caller broadcasts. Three things end a hold, whichever comes first:

1. **The initial batch has progressed.** The initial batch is the first root submission to the body: the activation
   of prepared work at admission, else the first root `Schedule`. `submitClaimed` knows it by `taskGroup.rootSubmitted`
   (spawns never set it) and calls `markEntering`: every new collection gets `taskCollection.hold`, and
   `hold.awaiting` becomes the set of touched branch indices. A submission that touched no branch (no tasks, or only
   statically empty ones) discharges at once. From then on `branchStarted(col, branch, started)` removes the branch
   from the set: `startWork` reports `started = true` (for a lane: child creation at the start gate), `dequeue`
   reports `started = false` (exhausted with zero yield, or dropped by `dropCollection` on cancellation). `Strict`
   discharges when the set empties; `Balanced` also at the first `started = true`. It is "one start per touched
   branch", not "every task handed out": `NewTasks(100)` on a limit-2 pool ends the hold at the first start. Later
   rounds and spawns never hold: `rootSubmitted` is already set.
2. **The body is sealed with no root submission.** `item.sealBody` discharges only when `!w.rootSubmitted`: an
   unknown batch closes as empty. A leave, `Retain` or `completeItem` after a nonempty initial batch keeps the hold
   until that batch starts, runs out, or is dropped — retention and further movement never bypass the backpressure.
   A failed leave with running work keeps the body open and therefore keeps the hold; the item is still stuck.
3. **The item finishes.** `finishItem` clears every hold and frees the tokens with everything else.

`taskCollection.hold` is a pointer to the hold, and `branchStarted` is a no-op once `hold.done`: a collection of a
retained body may be dequeued after the same item has acquired a new hold at a later fan-out, and must not touch it.

Consequences worth knowing. An item can appear in two units at once — the previous node (or its queued token) and
the fan-out — and `DebugUnitOccupants` reports it that way; with two retained fan-outs in a row an item
can hold two upstream tokens. Packaging decides pressure: an item that enters with one task and schedules the rest
later releases upstream sooner than one that enters with everything. The hold's life cycle depends only on item
state, never on the current dial, which is what makes `SetBackpressure` safe on a live conveyor (§11). No new wait
cycle appears: the two-token holder waits only for branch slots, which running tasks (which wait for nothing) or lane
children (which drain through their own series) free; a younger item that passed it waits at the next node's gate,
which the older item opens by passing (§14).

## 7. Fan-out and the branch runtime

### Tasks and sources

A `Task` is `{branch, src}`. A `taskSource` is a **lazy, stateful, single-use** producer of callbacks; `claim()` is
what detects a `Task` submitted twice. There are two sources, `singleSource` (`NewTask`) and `countSource`
(`NewTasks`). `pull` runs no user code, so the scheduler calls it under `run.mu`, which keeps the atomic slot reuse
of the branch workers. A source holds nothing but its own state, so dropped work needs no release step. The weight
(`WithWeight`, default 1) lives on `sourceState` and is the same for every callback of the source — which is what
keeps `countSource` O(1) in memory; a per-element weight is one `NewTask` per element. `weight()` is read before
`pull()`, so the room check never has to undo a pull.

### Bodies and scheduling

`FanOut.MoveTo` / `TryMoveTo` create the body at admission (`run.newBody`): an **unsealed**, idle task group with `atNode`
set and `hold` attached, stored in `item.pending`, body state `open`. Then `activateDormant` submits the prepared
work, if any (see "Dormant work" below); otherwise nothing is queued yet.

`FanOut.Schedule` adds to a body. Its steps, in order, and why the order matters:

1. static task validation (every task's branch belongs to this fan-out) before the context is touched, then the
   handle check;
2. `conveyor.resolveCaller`: a pool-work marker in the context names the **collection** whose work is calling (and
   through it the task group and the owning item); otherwise the context's item is the caller; neither is
   `ErrForeignContext`;
3. under the lock, the **stale** checks: a finished caller item, or, for pool work, a finished task group —
   `ErrStaleContext`. A lane child's own lifetime is judged here, *before* any redirect to its parent's task group, so a
   child's context used after its callback returned is refused even while the parent's body is busy;
4. `fanOut.bodyFor` resolves the body and classifies the addition: pool work adds to its own task group, which must be
   this fan-out's (`errInvalidUnit`, wrong target) — a **spawn**; a lane child whose `parentGroup.atNode` is this
   fan-out adds to the parent's task group — a spawn, checked before the scope check because the fan-out lives in the
   parent's scope; otherwise the item acts in its own scope (`validateScope`): state `bodyNone` with the fan-out
   ahead of `reachedRank` returns a nil task group — the work is **prepared** (`run.prepare`, after the `returned` and
   cancellation checks; a passed fan-out panics `errWrongEnterOrder`); else `openBody` requires state `open` — a
   **root**;
5. cancellation by both contexts (`item.cancelCause`); `Schedule` never blocks, so it makes this check itself. This
   is what stops a caller with a stripped context from queueing work for a canceled item. Then a body whose context
   is canceled (its first task error, §8) refuses the work with that cause, the `TaskError`;
6. `run.addToBody`: **claim** every source (`claimTasks`; the resubmission panic fires here, before the body is
   mutated), then `submitClaimed`: **group** into one `taskCollection` per branch in argument order,
   `insertCollection` each, on the first root addition (`taskGroup.rootSubmitted`) **mark** the collections as the
   initial batch if the body has a hold (`markEntering`, §6), **publish** the node's rank (idempotent max; the
   door), `pump` every touched branch, broadcast. New work clears the body's `joined` (§8).

Steps 3 to 6 run under `run.mu` with no user code, so `Schedule` is safe from any goroutine and tasks may call it
concurrently with the ItemProcessor. The runtime detects an expired *task group*, not an expired individual callback: the
pool-work context is one per collection (`taskCollection.workCtx`), so a goroutine that outlives its task while
sibling work keeps the task group busy is not detected — the documented callback lifetime contract.

### Dormant work

`run.prepare` (Schedule before entry) claims the sources and appends the tasks with a source to
`item.dormant[node]`, creating the entry if needed — an empty call still creates it, which is what makes the initial
batch known-empty. Nothing is queued, pulled, or published. `activateDormant`, called by `MoveTo` / `TryMoveTo` right
after `newBody` in the admission's lock hold, removes the entry and runs `submitClaimed(root = true)` on it: one root
submission, so several pre-entry calls form one initial batch, the hold's branches are marked and the rank published
before the item behind can pass the gate. A declined `TryMoveTo` never reaches it. `dropDormant(it, beforeRank)`
discards entries for fan-outs below `beforeRank`, releasing their sources on a goroutine (as `dropCollection` does);
`releaseBelow` calls it, and `completeItem` calls it with `math.MaxInt` right after setting `returned`. Nothing waits
for dormant work, and it is not reported to an Observer.

### Queue order

Each branch's queue holds collections **by item age** (`item.seq`), then submission order. `insertCollection` walks
from the tail while the tail's item is younger than the new collection's and inserts there: behind every queued
collection of the same item or an older one, ahead of the first that belongs to a younger item. The common case — a
submission by the youngest item with queued work — lands at the tail after one comparison. A collection's sources are
drained front to back, which is what makes the order the caller listed the tasks the order their work starts in.

Work is pulled from the **head** collection one freed slot at a time, so a free slot never goes to a younger item's
work while an older item has work queued. An inserted collection may **displace the head**, and pulls continue from
the new head. Removal is **by identity** (`dequeue`): a collection settles or is dropped from wherever it stands. The head case stays constant-time. Both ways a
collection leaves the queue — `settleCollection` when exhausted, `dropCollection` when its item is canceled — go
through `dequeue`, so each collection leaves exactly once, with one `Queued` decrement and one
`sourceExhausted` notification to its task group. A collection is dequeued as soon as its work has all been handed out, so
the branch's queue events count collections with work **not yet started**, never work merely still running; an
item with rounds or spawns may have several collections queued on one branch.

### Running

`pump` starts as many pieces as room and queued work allow, spawning one `branchWorker` per piece. `grabNext` starts
the next piece of the head collection: it reads the head source's weight, asks `unitHasRoom` for it, then pulls the
work inline and accounts it fully — or there is nothing to start. If the head collection's task group context is
canceled (the item is canceled, or the body has failed), `grabNext` drops the collection (`dropCollection`) and
retries with the next one, so the branch serves the next item at once. The in-package `assignHook` observes every
hand-out (a sync pull or a reservation) for the property tests.

**Strict FIFO at the head.** When the head's next piece does not fit, `grabNext` stops: lighter work behind it —
of the same item or a younger one — waits too, with no skip-ahead. That keeps the promise "a free slot never goes
to a younger item's work while an older item has work queued" true with weights, at the cost of idle capacity
while a heavy head waits. The room check comes after the cancellation drop, so a canceled head is dropped rather
than waited for — but only at the next hand-out attempt on that branch (a completion there, a `SetLimit`, a
`Schedule`): nothing pumps a branch on a cancellation alone. Liveness holds either way (a head that does not fit
means occupancy > 0, so a completion is coming), but lighter work behind a canceled head may wait in partial room
until then.

`startWork` decides where the weight is charged:

- a **`Lane`** (`branch.isLane()`): a child item is created and holds the branch's start gate itself with the task's
  weight, giving it up on its first move (or at its completion, on a lane with no interior nodes). The entrance's
  limit is 1, so the weight never changes admission there (any weight is admitted alone, as every child already is);
  it is stored so an Observer sees it, and it does **not** carry into the child's own `MoveTo` calls — the child weighs
  itself in the interior nodes with its own `WithWeight`;
- a **`Pool`** (otherwise): the work cannot travel, so the weight is charged to the scheduling item for the duration
  (`occupySlot`; `grabbed.weight` is what `runWork` gives back), and the callback gets a cached non-movable context
  (`withPoolWork` on the body's context, carrying its collection) whose use in a move or a `Wait` panics and which
  `Schedule` accepts.

`branchWorker` runs its piece, then keeps going with the next queued piece — possibly another item's — and, having
grabbed one, `pump`s the branch: the room a heavy piece gave back may fit several light ones, and a worker that only
took one for itself would leave the rest queued until the next completion. It exits when nothing is pullable, the
head does not fit, or the limit has been lowered below the current occupancy. Every other path that frees weight on
a branch goes through `freeUnit`, which pumps a branch's start gate itself.
**Release-on-completion** is what makes an item that scheduled more work than a branch's capacity drain through its
own completions; the **limit re-check on reuse** is what makes a `SetLimit` decrease actually shrink the pool.

## 8. Task groups

A `task group` is the handle for background work charged to one item: a `RetainFor` task, or the body of a fan-out.
It tracks two counters, all under `run.mu`:

- `unexhausted` — collections that may still produce work;
- `running` — tasks (or child items) started but not finished.

`idle()` is `unexhausted == 0 && running == 0`. A task group is also **sealed** or not:

| dimension   | values                                                                                                  |
|-------------|---------------------------------------------------------------------------------------------------------|
| sealed      | unsealed: the item's own path may still add (a root). Sealed: only the task group's own running work may add (a spawn). |
| busy / idle | busy: a collection may still produce work or a task is running.                                          |
| finished    | `Finished` closed: sealed **and** idle, decided in `settle` in the same step that made it so.            |

Every task group is born sealed (`newTaskGroup`) except a fan-out body (`newBody` clears `sealed`). A body is sealed by
`item.sealBody` from the leave's idle check, `tryEnterUnit`, `FanOut.Retain`, or `completeItem`. `settle` closes nothing
while the task group is unsealed — the item may still add work, so "all done" cannot be final. Once sealed, `Finished`
closes when idle. A leave seals an idle task group, so it closes at once; `FanOut.Retain` may seal a busy one, and it
closes later.

A spawn happens while its spawner is running, so a body cannot be idle with work still to come; a sealed task group goes
busy to busy or busy to idle, and sealed-and-idle is terminal. Adding to a finished task group is refused with
`ErrStaleContext` (§7 step 3).

**Context.** `ctx` is what the task group's tasks run with. A body gets its own, `context.WithCancelCause(it.ctx)` in
`newBody`; pool work (`withPoolWork`) and lane children (`newChildItem`) derive from it. A `RetainFor` task group uses
the item's context and has no `cancel`; `runRetain` hands the task `withRetainTask(ctx, retainUnit)`, a marked
context with which every node call panics `errCannotMove` (`checkTaskCtx`, the same check as for pool work). `settle`
cancels a finished body's context with nil, to release it.

`retainUnit` is the unit whose slot the task group holds until its work is done — the stage of a `RetainFor`, or the node
of a `FanOut.Retain`. It is nil while a fan-out's work is still the node's body: then the *item* holds the slot, because it
cannot leave until the work is done. `releaseRetained` frees the slot only if the item has already moved past that
node; if the item is still in it, the item's next move does the freeing (`releaseBelow` stops skipping the unit
once the task group has finished). Those two halves are the "whichever happens last" contract: an item never sits in a
node holding nothing, and a slot never outlives the work it was kept for. A retained task group's tasks may keep spawning
into it; the slot follows the whole tree.

`Retain` (the stage variant without a task) is not a task group. It adds a `stageHold` to `item.stageHolds`, which
`isRetaining` checks next to the task groups, and its `release` removes it and runs the same sweep as `releaseRetained`
(`run.releaseStageHold`). Only the first call of a `release` takes `mu`; later calls return on an atomic flag, so
calling it at every task start costs nothing. Holds are not joined by `completeItem`: a hold never released would
otherwise block the item, and with it every later item, forever. `finishItem` drops what is left, after the task groups were joined, so a release from
a task can never come after its slot was freed; only a goroutine the user started can outlive it. Both `Retain` and
`RetainFor` require the item to be in the stage now (`occupied > 0` and `reachedRank == u.rank`): occupancy alone is
not enough, as an earlier retain keeps the slot occupied after the item moved on, and whether that one has ended yet
is a race.

`hold` is the upstream hold the admission that opened this body deferred, nil under `Buffered` (§6).

`atNode` names the fan-out whose body the task group is. It names the task group in panic messages (`owner`, which
falls back to `retainUnit` for a `RetainFor` task group), lets `Schedule` tell a lane child's spawn into its parent's
fan-out from a move into another node, and is what `sealBody` indexes the body state by.

### Outcome

`err` is the outcome a join reports. Two ways an error reaches it:

- `recordErr(err, cause, u)` — a task (or child item) of the task group returned an error; `u` is where it ran (a
  branch's start gate, or the `RetainFor` stage), `cause` what it read as its context's cause (kept as `errCause`, see
  §12). The error first goes through `item.asAbort`: after the conveyor canceled the item it is the `ShutdownError`,
  stored as is and flagged `abandoned`, with no further effect. The first real error wins, as
  `&taskError{unit: u.handle(), err}`, and cancels the body's context (errgroup-style: the body, never the item). It
  replaces an abandonment cause stored earlier — the task group cannot be finished while its work is still
  running, so nothing has read that cause as final — and is never replaced itself. If the item's processor has already
  returned and the task group is not joined, nobody can take the error any more: `itemFailed` fails the item now.
- `recordAbandoned(cause)` — work was dropped without running because the item or the body was canceled. It records
  the cancellation cause, flagged `abandoned`, only if nothing is recorded yet, and cancels nothing. Without it a task
  group would settle clean whenever its work was skipped rather than failed, and a caller could not tell "all my work
  ran" from "most of it was thrown away" — which is the one thing a task group must never be ambiguous about, since it
  is what a pipeline uses to decide whether the item's effects are complete.

`joined` records that a **join** reported the settled outcome to the processor: `TaskGroup.Wait` on a finished task
group, `FanOut.Wait` on an idle body, or the leave's `closeBody`. From then on the processor decides what the outcome
means: what it returns is the item's result. New work scheduled into an open body clears `joined`, so a later join
must report it again. `Finished` alone never joins, and reading an outcome never changes it. An error of a task group
that is not joined fails the item (§10), so a failure can be handled or delayed but never lost.

All joins share one rule for a cancellation wake-up (of the item or the call context): a finished (for `FanOut.Wait`
and the leave: idle) task group with an error is joined and its error returned, since its outcome is settled; a clean
one leaves the cancellation cause as the answer, so a canceled item never gets nil; an unfinished one returns the cause
and stays unjoined.

`TaskGroup.Wait` is the only way to join a `RetainFor` or `FanOut.Retain` task group; `MoveTo` and `TryMoveTo` take no
task groups, so the processor chooses which node's slot it holds while it waits. `TaskGroup.Wait` resolves its caller
before taking the lock: a standalone task group (no run) returns its stored error; a task's context (pool work or a
`RetainFor` task) panics `errCannotMove`; a context without an item returns `ErrForeignContext`; another item's task
group panics `errForeignTaskGroup` (a lane child may wait only on task groups it created); under the lock a finished
item returns `ErrStaleContext`. Then `waitUntil(isFinished)` and the rule above.

`FanOut.Wait` is `waitUntil(idle)` on the open body, then the joined outcome (`err` as is: nil, the `TaskError`, or
an abort); it never seals, so the item may schedule again — unless the body failed, whose canceled context refuses
new work. A cancellation is returned wrapped with the node name.

## 9. Worker pools

There are **two** kinds of worker goroutine, and they must stay separate.

**Item pool** (`run.worker` / `acquireItem`): one worker per in-flight root item, running the ItemProcessor.
Workers self-propagate — creating an item spawns a replacement when nobody is standing by — and at most one worker
parks idle; extras retire, so the pool shrinks back after a burst instead of leaving a herd of idle waiters that
every broadcast wakes. "Standing by" is `idle + spawning`: `spawning` counts workers started but not yet arrived at
`acquireItem`, without which a fast ItemProcessor would spawn a fresh goroutine per item, unboundedly.

**Branch workers**: one per grabbed branch slot, described in §7.

Do not merge them. There is a producer/consumer dependency — an ItemProcessor worker blocks inside a `MoveTo` or a
`Wait` waiting for branch work to finish. If both ran on one bounded pool, a full set of ItemProcessor workers all
blocked on tasks would leave no worker to run those tasks (pool-inversion deadlock). Making a shared pool unbounded
avoids the deadlock but saves nothing and would forbid ever capping in-flight items. They also share only a shape
(loop-pull-until-empty); the substance is tightly coupled to `run.mu` / `cond` / `occupancy`, and a branch's capacity
is shared *across items*, so slot accounting must live in `run` state — which also rules out an `errgroup` with
`SetLimit`, whose limit is per-group.

## 10. Errors, cancellation and shutdown

**Fail-fast within a body, not the item.** A task error never cancels the item. The first real error of a fan-out
body cancels the body's own context (§8, `recordErr`): its running tasks and lane children see the cancellation, its
queued collections are dropped at the head (`grabNext`), and `Schedule` into it returns the `TaskError`. So a failing
tree terminates, while the item, its other bodies and its `RetainFor` tasks go on. A lane child's failure fails its
parent's body the same way (`itemFailed` → `parentGroup.recordErr`, with the lane as the unit). A `RetainFor` task
group has no context of its own: its error only becomes its outcome.

**The processor decides.** A join (§8) hands the outcome to the processor, and what it returns is the item's result:
the `TaskError` (or any error) fails the item, nil lets it go on. A task group the processor never joined decides for
it: its error is the item's error (`item.firstUnjoined`).

**Cancellation is judged by the item, not by the context passed.** `item.cancelCause` reads the cancellation cause
of the item's own context first, then the call context's, then — for an `UntilShutdown` context once shutdown has
begun — `run.shutdownErr`. It runs under `mu`, and every node method decides with it: the admission waits
and `TaskGroup.Wait` (`waitUntil`), the `TryMoveTo` preamble (`actingItem` with `checkCancel`), `Schedule`, `Wait`, and
`RetainFor`'s decision to run its task (`Retain` keeps its hold regardless: a canceled call context does not stop the item from moving on with its own). A context with cancellation stripped (`context.WithoutCancel`) therefore
cannot move, schedule, wait or retain for a canceled item, which is what keeps a canceled item from committing past
a failed older one; a derived context with a shorter deadline still works, since it inherits the item's cancellation
and adds its own. `FanOut.Retain` is the exception: it hands back the item's own task group whatever the cancellation
state.

**`completeItem`** runs after any item's processor returns — an ItemProcessor for a root item, a `TaskFunc` for a
child. Under the lock it maps the processor's error (`asAbort`), sets `returned`, drops dormant work, and cancels the
item's context on any processor error, an abort too (only a nil return lets the item's running tasks and `RetainFor`
tasks finish; a child has no cancel of its own). Then `settleOutcome` computes the effective error: the processor's
real error, else the first error of a task group the processor did not join (a `TaskError`, or an abort), else the
processor's error (nil or an abort). It is final from here — nobody can join for the item any more — so a failure is
reported now (`itemFailed`, once per item: `failReported`), not after the wait below; a task group that fails during
the wait reports itself from `recordErr`. Then `completeItem` **seals the open body** if any (state `closed`; without
this an idle body would never finish and the item would wait forever, and from here the item's own path is refused),
waits for every outstanding task group (a sealed body still grows from its running tasks until the tree is
exhausted), and runs `settleOutcome` again (idempotent), so an abort found only now still cascades. Outcomes:

- a **child's** failure goes to `parentGroup.recordErr` and fails the parent's body (above). After `finishItem` the
  child reports to `parentGroup.workDone`, which counts it done;
- a **root item's** failure goes to `failRoot`: `markShutdownLocked`, record it as the trigger (or, after the
  trigger, as `drainErr` if that is still nil: the first failure of the drain), and cancel every *later* item with
  `shutdownErr` (earlier ones are left to finish);
- a **root item's** abort (the effective error is a `ShutdownError`) while shutdown is in progress is the **abort
  cascade**: every later item is canceled with `shutdownErr` too. Returning nil never cascades, and a child's abort
  does not cascade by itself (it becomes its body's abandonment cause).

Both cascades run under `mu` before `finishItem`. A younger item can pass the aborted one only after it is unlinked,
so by then it is canceled: no younger item enters a node the aborted one did not reach, which leaves no gap.

Slots are released and the context canceled before a child's outcome is reported, so a parent joining the task group sees
the branch already released.

**`Defer`** functions (`item.defers`, root items only) run in `completeItem` after `finishItem` and the context
cancel, with the effective error, through `runDefers`. It runs them with Go's own `defer`, so they run last first and
the rest still run if one panics, and it releases `mu` while they run: the item holds no slots, so nobody waits on its
cleanup except what must. `inFlight` is decremented only after them, so `SetItemLimit` (and with it the worker count)
still counts an item in cleanup, and the drain timeout treats it as in flight — it cannot stop them, `Run` waits.

`Conveyor.Defer` resolves the root item from `ctx`: the item the context carries (for pool and `RetainFor` work, the
owner of its task group), then up through `parentGroup.it` for a lane child. Work running with `ctx` keeps every item on
that chain from completing, so a registration always lands before `completeItem` takes the list; a finished root means
a goroutine that outlived its item and panics with `ErrStaleContext` (a silent no-op would lose the cleanup).

There is no per-child `Defer`: a child's cleanup would run after its lane entrance is freed and with its body's context
still live, and which work counts as the child's (its interior nodes, not its parent's fan-out) is hard to state. A
child that needs cleanup joins its work (`TaskGroup.Wait`) and uses Go's `defer`.

**Shutdown** has two triggers — the `Run` context being canceled, or an item error. Both go through
`markShutdownLocked` (under `mu`): it sets `stopCreating`, records the first `trigger` with
`shutdownErr = &shutdownError{cause: trigger}`, cancels `run.shutdownCtx` with it, and closes `shutdownCh`.
`watchShutdown` then asks `conveyor.drainContext` (set by `WithDrainContext`, or by `WithDrainTimeout(d)` as a
deadline of `shutdownAt` + d, so a late watcher does not extend it) for the context that bounds the drain,
passing the shutdown cause, and cancels the in-flight items once that context is done — no func, or a
nil context from it, leaves them to finish. `drainErr` is set to that context's cause only if items are still in
flight when it is done and no root failure after the trigger set it first, so it stays nil when the run drained in
time. `drainErr` is thus the first problem of the drain, and never the trigger. The func is
asked at most once per run, and not at all if the run drains just as the shutdown is noticed; its `CancelFunc` runs
before `Run` returns, so a timer-backed context is released promptly. Cancellation goes through the common parent
`itemsCtx`, so items blocked in a node method return promptly; code inside an ItemProcessor that ignores its context
is not forcibly interrupted. Items already canceled individually keep their more specific cause, since the first
cancellation of a context wins.

**`UntilShutdown(ctx)`** resolves the item from ctx (a lane child's or a pool task's context resolves to its child
item or its owner) and returns `WithValue(WithCancelCause(ctx), untilShutdownCtxKey, mark)`. Values and the item's
cancellation are inherited. Its cancel is called with `shutdownErr`:

- at once, under `mu`, if shutdown has begun (born done);
- else by a `context.AfterFunc` on `run.shutdownCtx`. A second `AfterFunc` on the derived context stops the first
  once it is done, so the watch lives no longer than ctx; `Run` cancels `shutdownCtx` on return as a backstop.

The context made from the item's own ctx is cached on the item (`item.untilShutdown`), so a call in a loop costs one
registration per item; a call with any other ctx makes a new one, released when ctx or the item is done (a call per
loop step with a fresh `WithValue` ctx grows until then). A call with a ctx that already is an UntilShutdown context
of this run returns it without taking `mu`: the check reads `shutdownBegun`, an atomic mirror of `shutdownErr != nil`. Its `Done` is closed by a
goroutine, so it may lag the shutdown. Node methods do not rely on it: `cancelCause` checks `shutdownErr` under `mu`
for any context carrying the mark, in the same lock hold as the entry, so a move with it never succeeds once
`markShutdownLocked` has run, and a waiter woken by its broadcast fails.

**Abort classification** (`item.asAbort`, needs no lock). An error that is or wraps a `ShutdownError` is an abort
as is. Any other non-nil error is mapped to the item's context cause when that cause is a `ShutdownError` (the
conveyor canceled the item, so whatever it returns follows from that). Any other item cause (the processor's own
error, a lane child's failed body), or an item that is not canceled, keeps the error: an error wrapping `context.Canceled` from an item the
conveyor did not cancel is a failure, also after shutdown has begun (e.g. a read canceled through `UntilShutdown` and
returned as is).

**`ShutdownError`** is a sealed interface, so an ItemProcessor cannot fabricate a value that `completeItem` would
mistake for a shutdown abort — `isShutdown` can therefore trust `errors.As`.

**Panics are not recovered.** A panicking callback crashes the process; callbacks own their panic safety.

### Misuse: panic vs. returned error

The conveyor is a synchronization primitive, so it follows the std-lib rule (`sync.Mutex.Unlock` of an unlocked
mutex, a negative `sync.WaitGroup`): **misuse panics; genuine runtime conditions return.** Whether the misuse is
static wiring or a dynamic per-item contract violation is irrelevant.

- **Panic**, with unexported sentinels (`errInvalidUnit`, `errWrongScope`, `errCannotMove`, `errConveyorRunning`,
  `errConveyorFinalized`, `errStageNotEntered`, `errNothingToRetain`, `errBodyClosed`, `errWorkRetained`,
  `errWrongEnterOrder`, `errNodeAlreadyEntered`, `errInvalidValue`, `errNilTaskFunc`, `errTaskReused`,
  `errWeightReused`, `errForeignTaskGroup`): builder calls
  on a running or finalized conveyor; a handle from another conveyor, or one used with a context from another
  conveyor; a node outside the item's series; moving backward or re-entering a node; `Retain` / `RetainFor` / `Wait` on a node
  the item is not in, `Retain` with a context that carries no item, or `Schedule` for a fan-out the item has passed; `Schedule` / `Wait` through the item's
  own path at a body that is closed or retained; a task calling `Schedule` for a fan-out it does not run under; a resubmitted `Task`; a
  `DynamicWeight` passed to a move after an item entered with it, or while another move waits with it; a
  foreign task group; a node call with a `RetainFor` task's context, a move or a `Wait` attempted from a pool's
  non-movable work, or a lane child's `Wait` on its parent's
  fan-out (`errWrongScope`). They are unexported because a caller must not branch on them — they exist so the
  package's own tests can assert via `errors.Is`. The checks that run under `run.mu` are safe: the deferred `Unlock`
  still fires during the panic unwind.
- **Return**: context cancellation and `ShutdownError`, a `TaskError` from a join (`FanOut.Wait`, a leave,
  `TaskGroup.Wait`) or from `Schedule` into a failed body,
  `ErrForeignContext` / `ErrStaleContext` (both wrapping `ErrInvalidContext`), and `ErrConveyorAlreadyRunning`.

The context cases are the deliberate carve-out. A **stale** context — a finished item's, a lane child's whose
callback returned (`item.returned`, set when `completeItem` takes the lock, judged before a spawn into the parent's
fan-out), or pool work's whose task group has finished, including one decoupled from cancellation via
`context.WithoutCancel` — is
benign: a context outliving its owner, like a closed-channel receive. A **foreign** context is a mistake, but a
cleanly declinable one, not a memory-unsafe wiring bug like a foreign *handle*. A nil callback makes the
constructors and `RetainFor` panic (`RetainFor` checks it first, so the panic is at the call site, never in the task
goroutine). An out-of-range value panics the setters (`SetLimit` < 1, `SetQueueSize` / `SetItemLimit` < 0, an
unknown backpressure mode), the weights (`WithWeight`, `NewDynamicWeight`, `DynamicWeight.Set` < 1) and `NewTasks`
(count < 0) with `errInvalidValue`.

## 11. Dynamic capacity

`SetLimit` and `SetQueueSize` write an `atomic.Int64` on the unit and broadcast the live run, if any. Both are safe
from any goroutine at any time, and both are **admission-only, never preemptive**:

- a **raise** wakes waiters so they re-check admission at once, and re-`pump`s a branch so queued work starts;
- a **lower** is picked up lazily by the admission gate, which stops handing out slots beyond the new value; work
  already running keeps its slot and finishes normally. A growing tree keeps its running tasks and drains through
  completions.

`unitHasRoom` is the single place occupancy is compared against a limit, so a live change is observed uniformly by
`canEnter`, `pump` and the branch worker's pull-next. Because occupancy stores real weights (§1), a raise never
overbooks a node that holds an entry heavier than the old limit, and because an empty node admits any weight (§5), a
lower never strands a queued one. A limit below 1 or a negative queue size panics before the store.

`SetBackpressure` is the third dial, on a fan-out's node unit (`unit.backpressure`), and follows the same shape
(`setBackpressure` → `storeDial`: store under the live run's `mu`, broadcast). All three dials are stored under `mu`
while a run is live, because admission is a multi-step decision (predicate, node-or-room choice, the mode read in
`takeUnit`) that must see one value of each; the atomics remain for the lock-free getters and for stores before a run
exists. It is admission-only too, and never widens or narrows the entry predicate: it decides only whether the items
admitted from then on open an upstream hold, while items already inside were admitted under the mode of their time
and existing holds end on their own (§6). Prepared work does not snapshot the mode: the hold is created at
admission. An unknown value is stored as `BackpressureBalanced`.

## 12. Observability

Observability is push-only: an `Observer` (a struct of optional hooks, merged from every `WithObserver` option into
one hook list per event kind at `New`). There is no pull API; `DebugUnitOccupants` is the only point-in-time read.

State mutates under `run.mu`, and user code must not run there (re-entry would deadlock, a slow hook would stop the
run). So an event is **recorded under the lock and delivered after it**:

- every counter change goes through one funnel in observer.go (`addOccupied` / `addReleased` / `addQueued` /
  `addInFlight` / `addWorkers`), which appends a compact `obsEvent` to `run.events` if a hook wants that kind. With
  no observer this is a nil check;
- every release of `mu` goes through `run.unlock`, which takes the buffer, unlocks, and calls the hooks on the same
  goroutine. Buffers are pooled, so recording an event allocates nothing (the only allocation is `item.times`, once
  per item or lane child, when a `Released` hook is set);
- `sync.Cond.Wait` releases `mu` by itself, so every wait goes through `run.wait`: with pending events it delivers
  them (`run.flush`) and returns without waiting, like a spurious wake-up (every caller re-checks its condition in
  a loop). `flush` and `runDefers` take `mu` again in a defer, so a hook panic unwinds into callers that still hold
  the lock;
- a goroutine must not deliver while the pool counts it as standing by (`idle` or `spawning`): a slow hook would
  keep the other workers from creating items. So a worker is counted live in `spawnWorker`, and its start event is
  delivered by the spawner — the worker that just created an item — not by the new worker.

So a goroutine delivers exactly its own events, in order, and holds no lock while it does. Events of different
goroutines are not ordered against each other. To make that harmless, each event carries the change **and** the
level read under the lock: the sum of changes and the max of levels are exact in any order. Durations come from the
run's clock (`obsNow`, read only when some hook takes a duration): `item.times[unit].since` and `grabbed.since` are
the start of `Held`, `taskCollection.queuedSince` and the `waitFrom` of `enterUnit` the start of `Waited`. The
`waitFrom` of the move that succeeds is also the end of `Worked`: `takeUnit` and `takeQueue` store it as
`item.times[unit].left` for every unit the item moves on from (`markLeft`), and a unit released without it is one
the item ended in, so it gets the item's outcome as `Err` (`finishItem`). Pool work has no `left`: its `Worked` is
its `Held`, its `Err` the task's error. `Cause` is `context.Cause` of the work's context, read (`workCause`) right
after the callback returns with an error (`runWork`, `runRetain`), not under the lock: a later cancel — by the work's
own failure in `workDone` or `itemFailed`, or by another — was not seen by the work. The cause then travels with its
error: `recordErr` keeps it as `taskGroup.errCause`, and `settleOutcome` returns the pair of the outcome it picks —
the processor's error with the cause read at its return (none for a root item, whose context can only carry a
`ShutdownError` then), or the first unjoined task group's error with its `errCause`. A cancellation cause is its own
cause: an abort (`addReleased`, for every release), abandoned work (`recordAbandoned`). A `RetainFor` refused on a canceled item takes the cause of the
item's context, not of the call's (a deadline the caller added). Two tasks that fail on their own at once may both see
the first one's `TaskError`: the same race `recordErr` resolves by taking the first error.

No event may be lost — a consumer's sums would stay wrong forever — so there is no drop path, and `observers.deliver`
finishes the batch for the remaining hooks when one panics or calls `runtime.Goexit`, then re-panics with the first
value. `run.delivering`
counts deliveries in progress (incremented under `mu`), and `Run` waits for it to reach 0 (`waitDelivered`) after its
workers are gone, when nothing can record any more: every event has reached the hooks when `Run` returns, and the
sums are back at 0.

A branch's backlog reuses `run.queued`, the same counter a stage's waiting room uses, counting **collections** not
fully handed out — one per `Schedule` call that touched the branch, so an item may count several times (§7). The
fan-out's occupancy counts items inside, including empty-body visits and items whose leave failed. Under `Balanced`
or `Strict` a node's occupancy (or its queue count) also counts the token an item already admitted to the next
fan-out still holds (§6); held tokens are not reported as a separate figure, and dormant work is not reported at all. Nothing else is
shared: the admission side (`canEnterQueue` / `takeQueue` / `item.queuedAt`) is never reached for a branch's start
gate, because work is born there rather than moving to it.

## 13. Invariants

Break any of these and the model stops holding:

1. **No state without a token.** Every item and every running piece of work holds at least one slot, from creation
   to completion. An upstream hold adds a token to an item, never replaces one: the item holds the fan-out's slot as
   well, and the held token is freed by the same `releaseBelow` rule once the hold is discharged.
2. **`maxRank` is non-increasing with item age within a scope.** This is what makes the O(1) `it.prev` ordering
   gate correct. Publish only under `mu`, and never let a later item advance past an earlier one. A fan-out
   admission publishes the waiting room's rank; the waiting room behind it published the same rank. Equal is allowed.
3. **Admission is atomic.** Hold `mu` continuously from the `canEnter` check through the `occupy` mutation.
4. **One grant per piece of work, released on completion.** A running task holds its weight in slots (1 by default)
   and waits for nothing; a queued task holds nothing. This is what makes the design deadlock-free (see §14). The
   item is the only multi-token holder: under `Balanced` / `Strict` it keeps the previous node's token while queued
   work of its own waits for a branch slot, and what it waits for is freed by running tasks or lane children, never
   by another waiter.
5. **Per-branch order by item age.** A collection is inserted at its item's place — behind the queued work of the
   same item and of older ones, ahead of younger ones — and work is pulled from the head collection only. A fan-out
   publishes its rank at the item's initial batch (prepared work at admission, else the first `Schedule`, or leave,
   or `Retain`), never at a bare admission, so a younger item cannot queue before the older one has. Each collection leaves its queue exactly once, by identity, with one
   `Queued` decrement and one exhaustion notification.
6. **User code never runs under `run.mu`.** Task callbacks and `RetainFor` tasks run outside the lock; source pulls
   run no user code.
7. **A task group error is never lost.** A join hands it to the processor, whose return decides; a task group the
   processor never joined fails its item when the processor returns, or at once if it fails later. A root item's
   real error becomes the trigger, or the drain error if it is the first failure after the trigger; later ones are
   not reported, so the ItemProcessor logs them if needed.
8. **No slot outlives its item, and no item sits somewhere holding nothing.** The two halves of the retain
   handover, and of the upstream hold: a held token is freed by a discharge (the mode's start milestone, or a body
   sealed with no root submission) or by `finishItem`, whichever comes first, and every discharge goes through
   `dischargeHold` once. Dormant work holds nothing and is dropped when the item passes, returns, or finishes.
9. **A body is idle whenever it is seen idle.** A spawn is only accepted from running work of the same task group, so
   an idle task group cannot have work still to come; `Wait` and the leave may therefore decide on `idle()` alone. A sealed
   idle task group is finished and refuses additions.
10. **No root item gets past a failed or aborted older one.** That item cancels every younger one under `mu` before
    it is unlinked, and a younger item cannot pass it before then (§10).

## 14. Why one slot per task is deadlock-free

The classic trap: shared node `A` (limit 2) followed by exclusive `B`. Item 1 takes one slot of `A`, item 2 the
second; item 2 wants `B` (ordering-gated behind item 1), item 1 wants a *second* slot of `A` (full, held by item 2)
— both wait forever.

Modeling "I need K slots here" as K independent pieces of work, each grabbing **one** slot, running, and
**releasing on return**, splits hold-and-wait across two different entities: a running task holds one slot and
waits for nothing; a queued task holds nothing. No single entity ever holds-and-waits, so there is no cycle, even
with a branch's capacity fully shared across items. A weighted task changes none of this: it takes its `w` slots
in one grant at the moment it starts (never incrementally, so it never holds some and waits for the rest), and an
empty node admits any weight, so the head of a queue always starts eventually. Claiming an item's tasks before
queueing them — in `addToBody`, under one lock hold — is the other half: the work reaches the branches atomically,
in item order.

Growth adds no new kind of wait. A spawn is a non-blocking enqueue from a running holder; a task that wants the
result of spawned work must express the join as a continuation (the last sibling schedules the merge), because `Wait`
with a task's context panics. The item, which holds a fan-out slot and no branch slot, is the only thing that waits
for a body, and the body drains through the holders above. A younger item at the door waits for the older item's
initial batch, leave or `Retain`; the older item never waits on the younger one. Ordered insertion moves queue
positions only and creates no waits.

**The no-gap property and its limits.** A follow-up scheduled from a running task onto the *same* pool is queued
while the spawner still holds its slot; when the task returns, the freed slot goes to the head of the queue, which is
the spawner's item or an older one. On that pool there is no window in which the item held nothing while still having
work to do, so with a pool limit of 1 an unbroken same-pool chain keeps strict item order. The property does not
extend to a follow-up on another branch (it waits for a slot there, and a younger item's task may already be running),
to a lane child spawning after its first move (it no longer holds the entrance, so a younger item's child may be
created meanwhile), or to a later round through the item's own path (younger items' tasks may be running; the round is
queued ahead of their *queued* work and takes slots as they free). Ordering is defined at the moment a slot is handed
out, and never by preemption.

Alternatives that were considered and rejected, worth knowing before reintroducing one:

- *Atomic acquisition of a whole set of slots*: deadlock-free, but it idles capacity (an item needing 6 slots waits
  for 6 free even if 5 are idle) and gives no partial progress.
- *Age-priority on free slots*: the cycle above survives, because the holder is itself ordering-gated behind the
  waiter, so no slot ever frees to hand out.
- *Preemption / wound-wait*: only breaks the cycle by aborting in-flight work; acceptable solely for idempotent
  retriable reads, and it wastes work.

Ordering is deliberately *not* enforced *inside* a `Pool` — connections are fungible, queries independent. That is
the one place in the library where slots go first-come, first-served; many items use a pool concurrently, and the
downstream exclusive stage re-serializes the results.

## 15. Known trade-offs

- **Broadcast cost.** The single per-run `sync.Cond` is broadcast on every mutation, so wake-ups are O(waiters) per
  event. Under very high in-flight counts over very cheap nodes this shows up as spurious wakes. The mitigation in
  place is the item pool's: at most one idle worker parks, so a past burst does not leave a herd of waiters that
  every broadcast has to wake. (`releaseBelow` reports whether it actually freed anything, which would let a caller
  skip a pointless broadcast, but no caller uses that today.) Replacing the shared cond with per-item parking and
  per-node wait queues remains possible but is high risk — missed-wakeup liveness bugs — and note that "signal
  `it.next`" is not expressible with one `sync.Cond`, since `Signal` wakes an arbitrary waiter, so it collapses
  into per-item parking. Before attempting it, benchmark whether the single `run.mu` — which targeted wakes do not
  fix — is the actual bottleneck.
- **The door.** An item that enters a fan-out and schedules nothing for a long time holds the item behind it at the
  door (or in the waiting room) until it schedules, leaves or retains, whatever the fan-out's limit. User code runs
  between admission and the first `Schedule` with the door closed; the documented advice is to keep it short, or to
  prepare the work with `Schedule` before entering, which opens the door at admission.
- **Expired callbacks are detected per task group.** The runtime cannot tell one collection's callbacks apart (one
  context per collection), so a goroutine that outlives its task is detected only once the whole task group has
  finished.
- **Observer events of different goroutines are not ordered.** Each event carries the change and the level, so
  sums and peaks are exact, but a consumer cannot rebuild a global order of events.
- **A slow Observer hook slows the goroutine that called it**, and by the ordering rule the items behind that item.
- **Not all topologies are expressible**: windowing, feedback loops and splits without a join are outside the
  model, which always describes the path of one item.
