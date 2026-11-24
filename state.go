package conveyor

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// This file holds the lock-protected state machine that backs a run: creating items, the admission gate
// (canEnter / checkEnterOrder / enterUnit), the position transitions (occupy / releaseBelow / finishItem), and
// the lane runtime (per-lane queues + a worker per slot).
//
// All functions here assume run.mu is held by the caller unless noted. The blocking Stage / FanOut methods wrap
// them.
//
// Caller contract that the O(1) ordering gate relies on: an admission caller MUST hold mu continuously from the
// canEnter check through the occupy mutation, and MUST pass the ordering part before mutating. Letting a later
// item advance past an earlier one would break the "maxRank is non-increasing with item age among the items of a
// scope" invariant, and with it the correctness of checking only it.prev in canEnter.

// taskCollection is one item's ordered, lazily-consumed set of task sources for one branch — everything one
// submission scheduled there. A branch queue holds collections in item order (see insertCollection); work is pulled
// from the head collection one freed slot at a time, so a free slot never goes to a younger item's work while an
// older item has work queued. Consumed sources are nil'd as the collection advances, and an exhausted collection is
// removed from the queue immediately. Guarded by run.mu.
type taskCollection struct {
	it     *item      // the item that scheduled this work
	group  *taskGroup // the task group the work is charged to
	branch *branch
	// hold is set on the collections of an item's entering submission at a Balanced/Strict fan-out — its first root
	// Schedule there — and points at the upstream hold that submission must end (see upstreamHold). nil otherwise.
	hold *upstreamHold

	// sources in submission order; entries before srcIdx are consumed and nil'd.
	sources []taskSource
	srcIdx  int

	// workCtx is the context handed to this collection's work on a pool: the scheduling item's context, marked as
	// non-movable. Built once and shared by every piece of work here, so pool work costs no allocation per task.
	workCtx context.Context

	// queuedSince is when the collection was queued on its branch (a run.obsNow reading): the start of the Waited of
	// its tasks (see OccupiedEvent).
	queuedSince time.Duration
}

// nonMovableCtx returns (and caches) the context for pool work, which cannot travel. Caller holds run.mu.
func (col *taskCollection) nonMovableCtx() context.Context {
	if col.workCtx == nil {
		col.workCtx = withPoolWork(col.group.ctx, col)
	}
	return col.workCtx
}

// exhaustedNow reports whether every source has been consumed (nothing left to pull).
func (col *taskCollection) exhaustedNow() bool { return col.srcIdx >= len(col.sources) }

// curSource returns the source to pull from next. Caller ensures the collection is not exhausted.
func (col *taskCollection) curSource() taskSource { return col.sources[col.srcIdx] }

// trim drops leading sources known to be exhausted, releasing them for GC. Sources report exhaustion eagerly (right
// after their last pull).
func (col *taskCollection) trim() {
	for col.srcIdx < len(col.sources) && col.sources[col.srcIdx].exhausted() {
		col.sources[col.srcIdx] = nil
		col.srcIdx++
	}
}

// grabbed is one piece of branch work that has been accounted for and is ready to run: the slot is taken, the task
// group knows about it, and (on a lane) the child item exists and is linked.
type grabbed struct {
	col *taskCollection
	fn  TaskFunc
	// child is the child item running this work on a lane, or nil on a pool — then the work cannot travel and its
	// slot is charged to the scheduling item instead.
	child *item
	// weight is what the work took of the branch's limit; runWork gives the same amount back (pool work only — a
	// child's weight is released with the child).
	weight int
	// since is when pool work took its weight (see run.addOccupied): the start of its Held.
	since time.Duration
}

// scopeList is the in-flight list of one scope, ordered by creation. It gives an O(1) ordering gate (each item
// checks only its predecessor) and ordered iteration for shutdown.
type scopeList struct {
	head, tail *item
}

// newRun allocates a fresh run for one Run invocation. It finalizes the topology first (assigning ranks) so state
// built directly in tests still sees ranks; on the real path finalize already ran under runMu in tryRun.
func (c *conveyor) newRun() *run {
	c.finalize()
	n := len(c.units)
	r := &run{
		conveyor:    c,
		obs:         c.obs,
		occupancy:   make([]int, n),
		queued:      make([]int, n),
		taskQueues:  make([][]*taskCollection, n),
		scopes:      make([]scopeList, c.nextScope+1),
		shutdownCh:  make(chan struct{}),
		deliveredCh: make(chan struct{}, 1),
		obsBase:     time.Now(),
	}
	r.cond = sync.NewCond(&r.mu)
	return r
}

// --- item creation ---

// newRootItem creates a root item (one ItemProcessor call) occupying the implicit start stage, and links it into
// the root scope. Caller holds mu.
func (r *run) newRootItem() *item {
	r.nextItemNo++
	it := r.newItem(r.nextItemNo, 0)
	itemCtx, cancel := context.WithCancelCause(r.itemsCtx)
	it.ctx = withItem(itemCtx, it)
	it.cancel = cancel
	r.addInFlight(it, 1, nil)                          // the conveyor's own items only, not the children of lane work
	r.occupy(it, r.conveyor.units[0], true, 1, noWait) // the start stage: rank 0 of the root scope
	return it
}

// newChildItem creates a child item for work on a lane, occupying the lane's start gate with the task's weight w, and
// links it into the lane's scope. It inherits its parent's number, and its context derives from its body's: a child
// owns no cancel of its own, its failure cancels the body (see run.itemFailed). Caller holds mu.
func (r *run) newChildItem(col *taskCollection, w int) *item {
	l := col.branch
	it := r.newItem(col.it.no, l.series.id)
	it.parentGroup = col.group
	it.lane = l
	it.ctx = withItem(col.group.ctx, it)
	r.occupy(it, l.start, true, w, col.queuedSince) // the lane's start gate: rank 0 of the lane's scope
	return it
}

// newItem allocates an item of the given scope and appends it to that scope's in-flight list. Items are appended in
// creation order, which is what keeps each list ordered. Caller holds mu.
func (r *run) newItem(no int64, scope int) *item {
	n := len(r.occupancy)
	r.nextSeq++
	it := &item{
		no:       no,
		seq:      r.nextSeq,
		run:      r,
		scope:    scope,
		occupied: make([]int, n),
		entered:  make([]bool, n),
		body:     make([]bodyState, n),
		queuedAt: -1,
	}
	if r.wantsReleased() {
		it.times = make([]unitTimes, n)
	}
	list := &r.scopes[scope]
	it.prev = list.tail
	if list.tail != nil {
		list.tail.next = it
	} else {
		list.head = it
	}
	list.tail = it
	return it
}

// --- admission ---

// canEnter reports whether it may enter unit u with weight w right now: both capacity (room for w) and ordering (its
// binding predecessor in the same scope has already published u's rank or beyond). It is the transient part of
// admission (callers wait and re-check); the permanent order/re-entry misuse is caught separately (as a panic) by
// checkEnterOrder. Pool capacity is never part of it: a fan-out's backpressure mode decides what the item keeps
// holding after entering (see upstreamHold), not whether it enters.
func (r *run) canEnter(it *item, u *unit, w int) bool {
	if !r.unitHasRoom(u.index, w) {
		return false
	}
	if it.prev != nil && it.prev.maxRank < u.rank {
		return false
	}
	return true
}

// unitHasRoom reports whether unit j has room for weight w right now: w fits in what is left of the unit's current
// limit (which SetLimit may change concurrently), or the unit is empty — an entry heavier than the limit is admitted
// alone, so a limit lowered under a queued weight cannot strand it. For w == 1 this is the plain occupancy < limit.
// It is the single point where occupancy is compared against a limit, so a live SetLimit is observed uniformly by
// every admission path (canEnter, pump, the lane worker's pull-next). Caller holds mu.
func (r *run) unitHasRoom(j, w int) bool {
	occ := r.occupancy[j]
	// limit-occ, not occ+w: occ >= 0 and limit >= 1, so the difference cannot overflow where a sum could.
	return occ == 0 || w <= int(r.conveyor.units[j].limit.Load())-occ
}

// hasItemsRoom reports whether the conveyor's items-in-flight cap (SetItemLimit) allows another root item to be
// created right now; a limit <= 0 means unlimited. It is the sole gate acquireItem adds on top of the start
// stage's own admission, so a live SetItemLimit is observed the same way a live SetLimit is. Caller holds mu.
func (r *run) hasItemsRoom() bool {
	limit := r.conveyor.itemLimit.Load()
	return limit <= 0 || int64(r.inFlight) < limit
}

// canEnterQueue reports whether it may step into the waiting room in front of unit u right now: room there, and
// the same ordering rule as any other move, applied to the waiting room's own (lower) rank. Its counterpart for
// the node itself is canEnter; the two differ only in which counter and which rank they read, which is what keeps
// a queued item from letting a follower past it. Caller holds mu.
func (r *run) canEnterQueue(it *item, u *unit) bool {
	if r.queued[u.index] >= int(u.queueSize.Load()) {
		return false
	}
	if it.prev != nil && it.prev.maxRank < u.queueRank() {
		return false
	}
	return true
}

// checkEnterOrder enforces forward-only, once-per-node movement: a target behind the item's high-water rank is
// backward, and a node the item has ever entered cannot be re-entered. Both are misuse of the contract —
// programmer errors with no benign occurrence — so they panic rather than return, consistent with the package's
// other misuse checks. The caller holds mu; the deferred Unlock still runs during the panic unwind, so the run is
// not left locked.
func (r *run) checkEnterOrder(it *item, target *unit) {
	// The comparison is against the node's own rank, not its waiting room's: reaching the waiting room's rank means
	// being queued in front of *this* node, which is not a position this item can be in while calling MoveTo, and
	// treating it as one would report a re-entry as a backward move.
	switch {
	case target.rank < it.reachedRank:
		// reachedRank, not maxRank: an item that has been admitted to a fan-out but has not yet scheduled its work is
		// already there, even though the items behind it cannot see that yet.
		panic(fmt.Errorf("cannot move to %s: item has already advanced to %s; %w",
			target, r.conveyor.describeRank(it.scope, it.reachedRank), errWrongEnterOrder))
	case it.entered[target.index]:
		panic(fmt.Errorf("cannot re-enter %s: %w", target, errNodeAlreadyEntered))
	}
}

// enterUnit performs the move: through the node's waiting room if it has one, then into the node itself, releasing
// everything the item held behind it at each step (so the item behind can move up as early as possible).
//
// publish controls whether taking the target raises the item's high-water rank to the node's, which is what opens
// the ordering gate for the item behind. A stage publishes immediately; a fan-out defers it until the item's first
// Schedule, leave or Retain (see FanOut.MoveTo), so branch work stays in item order. Admission without publish, and
// a step into the waiting room, publish the waiting room's rank: the item really is in front of the node (or
// inside), and that rank lets the follower step aside into the waiting room while still holding it out of the node.
//
// There is one wait with two ways forward — room in the node, or room to step aside in front of it — rather than a
// decision up front about which to wait for. Two things follow from that. An item walks straight into a free node
// and never touches the waiting room, so a queue costs nothing when the stage is keeping up. And because both ways
// are re-tested on every wake-up, a waiting room that is created or enlarged while an item is already waiting takes
// effect for that item at once, which is the same admission-only promise SetLimit makes (see setQueueSize).
//
// A move that fails while the item waits in the waiting room leaves it standing there with its queued slot; a retry
// to the same node resumes waiting for the node from there, taking no second slot. The weight is the call's: a
// retry may bring another, and the one admitted is the one charged. A DynamicWeight is read at every check, and the
// weight of the check that passed is the one charged: mu is held from that check to the take, so a Set in between
// counts as one after the entry (see DynamicWeight.fix).
//
// Caller holds mu and has passed checkEnterOrder.
func (r *run) enterUnit(ctx context.Context, it *item, target *unit, publish bool, cfg moveConfig) error {
	if d := cfg.dyn; d != nil {
		d.attach(r) // panics on a weight that has served its entry (misuse)
		defer d.detach()
	}
	// Leaving a fan-out means seeing its work finish: that work is the node's body. This precedes even the step into
	// the target's waiting room, since stepping aside would release the fan-out's slot while its work still runs.
	if err := r.joinPending(ctx, it); err != nil {
		return err
	}
	waitFrom := r.obsNow()
	var w int // the weight of the last admission check
	fits := func() bool {
		w = cfg.load()
		return r.canEnter(it, target, w)
	}
	if it.queuedAt != target.index {
		for {
			if err := r.waitUntil(ctx, it, func() bool {
				return fits() || r.canEnterQueue(it, target)
			}); err != nil {
				return err
			}
			if r.canEnter(it, target, w) {
				r.takeUnit(it, target, publish, w, waitFrom)
				cfg.entered(w)
				return nil
			}
			if r.canEnterQueue(it, target) {
				// Only the waiting room is open: step aside (releasing the previous node) and wait for the node from
				// there.
				r.takeQueue(it, target, waitFrom)
				break
			}
			// Neither is open any more: a capacity dial (SetLimit, SetQueueSize) moved between the
			// predicate and here. The dials are stored under mu while a run is live, so this is a backstop; wait again
			// rather than step into a room that has no space.
		}
	}
	if err := r.waitUntil(ctx, it, fits); err != nil {
		return err
	}
	r.takeUnit(it, target, publish, w, waitFrom)
	cfg.entered(w)
	return nil
}

// takeQueue steps the item into the waiting room in front of u: it takes a queued slot, publishes the waiting
// room's rank and releases everything the item held behind it — which is the entire point of a waiting room, since
// what it gives up the previous node for is the right to stand here. It deliberately does not mark u entered: the
// item has not been in the node yet, so a move that fails while waiting here leaves the node still enterable.
// waitFrom is when the move began (see run.markLeft). Caller holds mu.
func (r *run) takeQueue(it *item, u *unit, waitFrom time.Duration) {
	r.markLeft(it, u.queueRank(), waitFrom)
	// An item waits in one place at a time: a slot left in front of an earlier node by a failed move is given back.
	r.leaveQueue(it, it.queuedAt)
	r.addQueued(u.index, 1)
	it.queuedAt = u.index
	if q := u.queueRank(); q > it.reachedRank {
		it.reachedRank = q
		if q > it.maxRank {
			it.maxRank = q
		}
	}
	r.releaseBelow(it, u.queueRank())
	r.cond.Broadcast()
}

// leaveQueue drops the queued slot the item holds in front of unit j, if it holds one. j may be -1 ("wherever it
// is queued, if anywhere"), which is a no-op for an item that is not waiting. Caller holds mu.
func (r *run) leaveQueue(it *item, j int) {
	if j < 0 || it.queuedAt != j {
		return
	}
	r.addQueued(j, -1)
	it.queuedAt = -1
}

// tryEnterUnit is the non-waiting variant of enterUnit: it moves the item in only if that can be done without
// blocking, and reports whether it did. On false nothing is mutated — the item stays exactly where it was and the
// unit is not marked entered, so a later attempt (a retry, or a plain MoveTo) is still legal.
//
// A waiting room in front of the node is deliberately bypassed, so the item needs room in the node itself. Stepping
// into it would admit the item (releasing the previous node, spending its once-per-node entry) and *then* leave it
// blocked for a node slot with no way back — which is the opposite of what a non-waiting entry promises. See
// Stage.TryMoveTo for the reasoning and how it differs from a buffered-channel send. Nothing else depends on an item
// having passed through the waiting room (releaseBelow looks at held slots, and the once-per-node flag belongs to
// the node), so entering directly is safe.
//
// Bypassing the waiting room does not let this item jump one that is already in it: canEnter tests the node's rank,
// and an item waiting in front of the node has published only the waiting room's lower rank, so the ordering gate
// still refuses. Declining here is exactly right — the item ahead is about to take that slot.
//
// An item whose fan-out body is busy is declined too: it may not leave that node yet, and waiting for it is exactly
// what this variant promises not to do. So "no room" and "my own work is not done" are the same answer — nothing
// happened, try again later. An idle body is closed only once the item is about to be admitted, in the same lock
// hold: a declined attempt must not leave the item inside with no body to add to.
//
// Caller holds mu and has passed checkEnterOrder.
func (r *run) tryEnterUnit(it *item, target *unit, publish bool, cfg moveConfig) (bool, error) {
	if d := cfg.dyn; d != nil {
		d.attach(r) // panics on a weight that has served its entry (misuse)
		defer d.detach()
	}
	if body := it.pending; body != nil && !body.idle() {
		return false, nil
	}
	w := cfg.load()
	if !r.canEnter(it, target, w) {
		return false, nil
	}
	if body := it.pending; body != nil {
		// Leaving an idle body costs no wait, and joins it: a failed body is reported, and the item stays.
		if err := r.closeBody(it, body); err != nil {
			return false, err
		}
	}
	r.takeUnit(it, target, publish, w, noWait)
	cfg.entered(w)
	return true, nil
}

// joinPending waits for the item's open body — the work it has outstanding at the fan-out it currently occupies — to
// go idle, then closes it. It is what makes a fan-out a node an item passes through rather than a place it drops work
// off: the tasks are the node's body, so the item cannot leave before they are done, and the fan-out's limit
// therefore bounds how many items have work outstanding.
//
// The item keeps its fan-out slot for the whole wait — that is the point — so the items behind it stay out, which is
// the backpressure. The body is closed at the idle check, before the admission wait for the target: a leave that
// fails afterwards leaves it closed (see enterUnit). Caller holds mu; on return the lock is still held.
func (r *run) joinPending(ctx context.Context, it *item) error {
	w := it.pending
	if w == nil {
		return nil
	}
	if !w.idle() {
		if err := r.waitUntil(ctx, it, w.idle); err != nil {
			if !w.idle() {
				// Canceled with work still running: the body stays open, so completeItem accounts for it. A leave
				// never returns nil for a canceled item.
				return err
			}
			// Idle after all: the body's own outcome is settled, so it is joined and its error, if any, is the answer.
			// A clean one leaves the cause.
			if bodyErr := r.closeBody(it, w); bodyErr != nil {
				return bodyErr
			}
			return err
		}
	}
	return r.closeBody(it, w)
}

// closeBody closes the item's idle open body w as the item leaves: the task group is sealed and so finishes, it is
// joined (the item is about to be told its outcome), and the body state becomes closed. It returns the body's outcome:
// nil, a TaskError, or an abort. Caller holds mu.
func (r *run) closeBody(it *item, w *taskGroup) error {
	it.sealBody(w, bodyClosed)
	w.joined = true
	r.cond.Broadcast()
	return w.err
}

// takeUnit is the mutation half of a move: occupy u with weight w, release everything the item held behind it, wake
// the waiters that may now proceed. Every entry path funnels through it once admissibility has been established (by
// waiting, in enterUnit, or by a single check in tryEnterUnit). waitFrom is when the item began to wait for u (see
// run.addOccupied). Caller holds mu.
func (r *run) takeUnit(it *item, u *unit, publish bool, w int, waitFrom time.Duration) {
	r.markLeft(it, u.rank, waitFrom)
	r.occupy(it, u, publish, w, waitFrom)
	if u.holdsUpstream() {
		// The release admission would do is deferred: the token stays with the item until its initial batch has made
		// progress (see upstreamHold). Everything else the item may still hold behind it is released as usual.
		r.newHold(it, u)
	}
	r.releaseBelow(it, u.rank)
	r.cond.Broadcast()
}

// occupy takes w slots of unit u for it — the real weight, never clamped to the limit, so a later SetLimit raise
// cannot overbook the unit — records that u has been entered, and raises the item's high-water rank: to u's rank if
// publish, else to the waiting room's (see enterUnit). Caller holds mu.
func (r *run) occupy(it *item, u *unit, publish bool, w int, waitFrom time.Duration) {
	since := r.addOccupied(u.index, w, waitFrom)
	if it.times != nil {
		it.times[u.index] = unitTimes{since: since, left: notLeft}
	}
	it.occupied[u.index] += w
	it.entered[u.index] = true
	if u.rank > it.reachedRank {
		it.reachedRank = u.rank
	}
	published := u.queueRank()
	if publish {
		published = u.rank
	}
	if published > it.maxRank {
		it.maxRank = published
	}
}

// occupySlot / releaseSlot take/return w slots of unit j for it without touching rank or entered — used for pool
// slots held on behalf of a running task (caller holds mu). occupySlot returns the since that releaseSlot wants (see
// run.addOccupied); releaseSlot takes the task's error and the cause of its context (see run.workCause).
func (r *run) occupySlot(it *item, j, w int, waitFrom time.Duration) time.Duration {
	it.occupied[j] += w
	return r.addOccupied(j, w, waitFrom)
}

func (r *run) releaseSlot(it *item, j, w int, since time.Duration, err, cause error) {
	r.addReleased(j, w, unitTimes{since: since, left: notLeft}, err, cause)
	it.occupied[j] -= w
}

// markLeft records that the item began a move at waitFrom (noWait: now): the end of the Worked of every unit of its
// scope below beforeRank that it has not moved on from yet. Called once the move succeeds, so the wait of a failed
// one stays in Worked. Caller holds mu.
func (r *run) markLeft(it *item, beforeRank int, waitFrom time.Duration) {
	if it.times == nil {
		return
	}
	if waitFrom == noWait {
		waitFrom = r.obsNow()
	}
	for _, u := range r.conveyor.scopeUnits[it.scope] {
		if t := &it.times[u.index]; u.rank < beforeRank && t.left == notLeft {
			t.left = waitFrom
		}
	}
}

// --- release ---

// releaseBelow frees every slot the item holds in units of its own scope with rank strictly below beforeRank,
// except a unit kept by a live RetainFor task group or an unreleased Retain (that slot is freed when the task returns
// or the hold is released, or when the item moves on — whichever is later, so the item never sits somewhere holding
// nothing). It reports whether any
// slot was actually freed. Caller holds mu and must broadcast.
//
// A queued slot is released by the same rank rule as everything else, which is what makes the waiting room
// disappear the moment the item is admitted to the node: the node's own rank is one above its waiting room's, so
// the ordinary releaseBelow inside takeUnit performs the swap. Nothing else needs to know about it.
func (r *run) releaseBelow(it *item, beforeRank int) bool {
	r.dropDormant(it, beforeRank) // work prepared for a fan-out the item is now past will never be activated
	freed := false
	if j := it.queuedAt; j >= 0 && r.conveyor.units[j].queueRank() < beforeRank {
		r.leaveQueue(it, j)
		freed = true
	}
	for _, u := range r.conveyor.scopeUnits[it.scope] {
		if u.rank >= beforeRank || it.occupied[u.index] == 0 {
			continue
		}
		if it.isRetaining(u.index) || it.holdsUnit(u.index) {
			continue
		}
		freed = r.freeUnit(it, u, nil, nil) || freed
	}
	return freed
}

// --- dormant work (Schedule before entry) ---

// prepare stores tasks as the item's dormant work for f, a fan-out ahead of it that it has not entered: the sources
// are claimed (a resubmitted Task panics here) and kept with the item, nothing is queued, pulled, or published. An
// empty call still creates the entry, which is what makes the initial batch known-empty. Caller holds mu.
func (r *run) prepare(it *item, f *fanOut, tasks []Task) {
	claimTasks(tasks)
	if it.dormant == nil {
		it.dormant = make(map[int]*dormantWork, 1)
	}
	d := it.dormant[f.node.index]
	if d == nil {
		d = &dormantWork{}
		it.dormant[f.node.index] = d
	}
	for _, t := range tasks {
		if t.src != nil {
			d.tasks = append(d.tasks, t)
		}
	}
}

// activateDormant submits the work the item prepared for f, if any, as the initial batch of its fresh body w: one
// root submission, in the same lock hold as the admission, so the rank is published (and the hold's branches are
// marked) before the item behind can pass the gate. Caller holds mu.
func (r *run) activateDormant(it *item, w *taskGroup, f *fanOut) {
	d, ok := it.dormant[f.node.index]
	if !ok {
		return
	}
	delete(it.dormant, f.node.index)
	r.submitClaimed(it, w, f, d.tasks, true)
}

// dropDormant discards the work the item prepared for fan-outs of rank below beforeRank: the item has passed them
// without entering (or, with beforeRank past every rank, is over), so it will never be activated. Caller holds mu.
func (r *run) dropDormant(it *item, beforeRank int) {
	for j := range it.dormant {
		if r.conveyor.units[j].rank < beforeRank {
			delete(it.dormant, j)
		}
	}
}

// dropDormantIfCanceled discards all of the item's prepared work if the item's own context is canceled: a canceled
// item can enter no node, so the work can never be activated, and holding its sources until the processor returns
// would keep their closures alive for a processor that winds down slowly. Called where a node method observes the
// cancellation. Caller holds mu.
func (r *run) dropDormantIfCanceled(it *item) {
	if it.dormant != nil && context.Cause(it.ctx) != nil {
		r.dropDormant(it, math.MaxInt)
	}
}

// --- upstream hold (Balanced / Strict backpressure) ---

// upstreamHold is the release a Balanced or Strict admission deferred: the one token the item would have given up on
// entering the fan-out — the previous node's slot, or the queued token when it was admitted from the fan-out's waiting
// room (takeQueue released the previous node already) — kept until the item's first Schedule has made progress. It is a
// kind of ownership separate from taskGroup.retainUnit: releaseBelow skips a held unit the way it skips a retained one,
// so the sweep an unrelated RetainFor completion or Retain release triggers cannot free it, and a unit both hold is
// freed only when both have ended. A held queued token is owned by the hold outright: newHold takes it off
// item.queuedAt, so a later takeQueue cannot give it back, and dischargeHold returns the count.
//
// The hold ends (dischargeHold) when the entering submission — the item's first root Schedule at the fan-out — has
// reached the mode's milestone (branchStarted): under Strict, one start on every branch it touched, or that branch
// leaving the queue without one (exhausted with zero yield, or dropped on cancellation); under Balanced, one start
// anywhere, or every touched branch leaving the queue without one. A body sealed (leave, Retain, processor return)
// before any root submission closes as an empty batch and ends the hold too; a sealed body with its batch still
// queued keeps it — retention and further movement never bypass the backpressure. finishItem clears whatever is
// left. The mode is snapshotted at admission and the life cycle depends only on item state, never on the current
// dial, which is what makes SetBackpressure safe on a live conveyor.
type upstreamHold struct {
	// at is the fan-out node whose admission opened the hold; newBody attaches the hold to that body's task group.
	at *unit
	// mode is the backpressure mode the admission saw (never Buffered, which opens no hold).
	mode FanOutBackpressure
	// queued says the held token is a queued slot in front of queuedUnit; else unit is the index of the held unit,
	// or -1 when the item had nothing behind it to hold.
	queued     bool
	queuedUnit int
	unit       int
	// awaiting is the set of branch indices the entering submission touched that have neither started nor run out.
	// nil until the entering submission; the hold is discharged when it empties (Strict), or at the first start
	// (Balanced).
	awaiting map[int]struct{}
	// done is set by dischargeHold, so a late branch report is a no-op.
	done bool
}

// newHold records the token the admission to u would have released and adds it to the item's holds: the queued slot
// if the item is waiting anywhere (taken over from item.queuedAt), else the highest-rank unit below u the item
// occupies — whether or not a RetainFor task group, a Retain or an earlier hold has it too, so a unit under several
// is freed only when all have ended. Caller holds mu.
func (r *run) newHold(it *item, u *unit) *upstreamHold {
	h := &upstreamHold{at: u, mode: u.backpressureMode(), unit: -1}
	if it.queuedAt >= 0 {
		h.queued, h.queuedUnit = true, it.queuedAt
		it.queuedAt = -1 // the count in r.queued now belongs to the hold
	} else {
		for _, o := range r.conveyor.scopeUnits[it.scope] {
			if o.rank >= u.rank || it.occupied[o.index] == 0 {
				continue
			}
			if h.unit < 0 || o.rank > r.conveyor.units[h.unit].rank {
				h.unit = o.index
			}
		}
	}
	it.holds = append(it.holds, h)
	return h
}

// dischargeHold ends the hold h of it, if it has not ended yet, and performs the release it deferred: a held queued
// token is given back; a held unit is swept by the ordinary rule (everything behind the item's current position),
// which leaves it alone while another live hold or a retaining task group still needs it. Every discharge path funnels
// through here, so the hold ends exactly once. Caller holds mu and must broadcast.
func (r *run) dischargeHold(it *item, h *upstreamHold) {
	if h.done {
		return
	}
	h.done = true
	it.holds = slices.DeleteFunc(it.holds, func(x *upstreamHold) bool { return x == h })
	if it.finished {
		return // finishItem has swept everything already
	}
	if h.queued {
		r.addQueued(h.queuedUnit, -1)
	}
	r.releaseBelow(it, it.reachedRank)
}

// markEntering makes the collections of the first root submission to body w the ones that end its hold: each is
// tagged with the hold and its branch joins the awaiting set. A submission that touched no branch discharges at
// once. Caller holds mu and must broadcast.
func (r *run) markEntering(w *taskGroup, cols []*taskCollection) {
	h := w.hold
	if h == nil || h.done {
		return
	}
	if len(cols) == 0 {
		r.dischargeHold(w.it, h)
		return
	}
	h.awaiting = make(map[int]struct{}, len(cols))
	for _, col := range cols {
		col.hold = h
		h.awaiting[col.branch.start.index] = struct{}{}
	}
}

// branchStarted records that an entering collection on branchIdx has had its first start (started), or has left the
// queue without one (exhausted with zero yield, or dropped), and discharges the hold once the mode's milestone is
// reached: Balanced at the first start, either mode once every touched branch has started or run out. A collection
// whose hold has already ended is a no-op. Caller holds mu and must broadcast.
func (r *run) branchStarted(col *taskCollection, branchIdx int, started bool) {
	h := col.hold
	if h == nil || h.done {
		return
	}
	delete(h.awaiting, branchIdx)
	if len(h.awaiting) == 0 || (started && h.mode == BackpressureBalanced) {
		r.dischargeHold(col.it, h)
	}
}

// freeUnit releases every slot the item holds in unit u and reports whether it held any. err is the item's outcome
// and cause its ReleasedEvent.Cause, both reported if it ended in u. Freeing a lane's start gate pumps that lane: the
// next queued piece of work may start now. Caller holds mu and must broadcast.
func (r *run) freeUnit(it *item, u *unit, err, cause error) bool {
	n := it.occupied[u.index]
	if n == 0 {
		return false
	}
	var t unitTimes
	if it.times != nil {
		t = it.times[u.index]
	}
	r.addReleased(u.index, n, t, err, cause)
	it.occupied[u.index] = 0
	if u.kind == kindStart && u.branchSeries != nil {
		r.pump(u.index)
	}
	return true
}

// finishItem releases every slot the item still holds, marks it finished and unlinks it from its scope's list; err
// and cause go to the unit it ended in (see freeUnit). Like the other mutations it can unblock waiters, so the caller
// must broadcast. Caller holds mu.
//
// It sweeps every unit of the conveyor, not just its own scope's (as releaseBelow does), because an item can hold a
// slot outside its scope: pool work cannot travel, so startWork charges its slot to the scheduling item, which lives
// in the parent scope. By the time an item gets here completeItem has already waited for all of its task groups, so
// those slots are gone — the wider sweep is a backstop that keeps the "no slot outlives its item" invariant true of
// this function alone, rather than of the order its callers run in.
func (r *run) finishItem(it *item, err, cause error) {
	// A Retain hold never released ends here; its slot is freed below.
	it.stageHolds = nil
	for _, h := range it.holds { // held units are swept below; held queued tokens are given back here
		h.done = true
		if h.queued {
			r.addQueued(h.queuedUnit, -1)
		}
	}
	it.holds = nil
	r.leaveQueue(it, it.queuedAt) // an item canceled while waiting in front of a node still holds a queued slot
	for _, u := range r.conveyor.units {
		r.freeUnit(it, u, err, cause)
	}
	it.finished = true
	r.unlink(it)
}

// unlink removes it from its scope's in-flight list, patching its neighbours (and head/tail) so the remaining
// items stay ordered and each keeps a correct predecessor.
func (r *run) unlink(it *item) {
	list := &r.scopes[it.scope]
	if it.prev != nil {
		it.prev.next = it.next
	} else {
		list.head = it.next
	}
	if it.next != nil {
		it.next.prev = it.prev
	} else {
		list.tail = it.prev
	}
	it.prev, it.next = nil, nil
}

// --- branch runtime ---

// insertCollection places col in the branch's queue at its item's place — behind every queued collection of the same
// item or an older one, ahead of the first that belongs to a younger item (age is item.seq) — and registers it on its
// task group. Caller holds mu.
//
// Walking from the tail is what makes the common case constant-time: a submission by the youngest item with queued
// work, which is every submission when each item submits once right after entering, lands at the tail after one
// comparison. Only a submission by an item with younger items queued behind it walks further. An inserted collection
// may displace the head; pulls simply continue from the new head.
//
// It also counts the collection in run.queued, the same counter a stage's waiting room uses — a branch's queue is its
// waiting room, and this is what an Observer sees as the branch's backlog (see QueueEvent). Nothing else is shared:
// the admission side (canEnterQueue / takeQueue / item.queuedAt) is never reached for a branch's start gate, because
// work is born there rather than moving to it, so the counter is the branch's alone.
func (r *run) insertCollection(branchIdx int, col *taskCollection) {
	q := r.taskQueues[branchIdx]
	i := len(q)
	for i > 0 && q[i-1].it.seq > col.it.seq {
		i--
	}
	q = append(q, nil)
	copy(q[i+1:], q[i:])
	q[i] = col
	r.taskQueues[branchIdx] = q
	col.queuedSince = r.obsNow()
	r.addQueued(branchIdx, 1)
	col.group.addSource()
}

// dequeue removes col from the branch's queue, wherever it stands, and uncounts it. Both ways a collection leaves the
// queue (settled or dropped) funnel through here, so the backlog gauge cannot drift from the queue itself, and each
// collection leaves exactly once. Removal is by identity, not "the head", so a dropped collection may stand anywhere.
// The head case stays constant-time (clear the pointer, reslice), so draining a long backlog is linear; the vacated
// slot is zeroed so the backing array does not pin the collection until reallocation. Caller holds mu.
func (r *run) dequeue(branchIdx int, col *taskCollection) {
	q := r.taskQueues[branchIdx]
	if q[0] == col {
		q[0] = nil
		r.taskQueues[branchIdx] = q[1:]
	} else {
		i := 1
		for q[i] != col {
			i++
		}
		copy(q[i:], q[i+1:])
		q[len(q)-1] = nil
		r.taskQueues[branchIdx] = q[:len(q)-1]
	}
	r.addQueued(branchIdx, -1)
	if col.hold != nil {
		r.branchStarted(col, branchIdx, false) // an entering collection that left without a start still ends its wait
	}
}

// head returns the branch's head collection, or nil when the queue is empty. Per-branch item ordering forbids pulling
// past the head. Caller holds mu.
func (r *run) head(branchIdx int) *taskCollection {
	q := r.taskQueues[branchIdx]
	if len(q) == 0 {
		return nil
	}
	return q[0]
}

// settleCollection trims col and, once the whole collection is exhausted, removes it from the branch's queue — from
// then on nothing references it — and tells its task group one source is done. Because a collection leaves the queue
// as soon as its work has all been handed out, the backlog counts items with work not yet started, never work merely
// still running. Caller holds mu and must broadcast.
func (r *run) settleCollection(branchIdx int, col *taskCollection) {
	col.trim()
	if !col.exhaustedNow() {
		return
	}
	r.dequeue(branchIdx, col)
	col.group.sourceExhausted()
}

// dropCollection abandons col because its item is canceled: the work it has not handed out yet will never run, so the
// collection is removed from the queue and its task group is told the source is done (which is what lets the task group
// resolve — see TaskGroup). The task group records why the work was abandoned, so it cannot report a clean finish for
// work that never ran (see taskGroup.recordAbandoned). Caller holds mu and must broadcast.
func (r *run) dropCollection(branchIdx int, col *taskCollection, cause error) {
	r.dequeue(branchIdx, col)
	col.sources, col.srcIdx = nil, 0 // the collection is unreachable now; let its sources go
	col.group.recordAbandoned(cause)
	col.group.sourceExhausted()
}

// grabNext tries to start the next piece of work of the head collection on the branch: the work is pulled inline (no
// user code) and fully accounted, ready to run (ok == true). It reports false when there is nothing to start (an
// empty queue, or no room for the head's next weight — lighter work behind it waits too, so a free slot never goes to
// a younger item's work). Caller holds mu and must broadcast, as a pull can exhaust the head and settle its task
// group.
func (r *run) grabNext(branchIdx int) (g grabbed, ok bool) {
	for {
		col := r.head(branchIdx)
		if col == nil {
			return grabbed{}, false
		}
		if cause := context.Cause(col.group.ctx); cause != nil {
			// The item or the body is canceled (shutdown, the processor's failure, or the body's first error): its
			// remaining work will never run, so drop it
			// rather than starting callbacks that would only find a canceled context. This lets the lane serve the
			// next item at once. Whether an item is allowed to keep working is decided per item, never per task — a
			// task is part of one item's work in a node, so an item still allowed to continue pulls and runs all of
			// its tasks whatever shape they came in.
			r.dropCollection(branchIdx, col, cause)
			continue
		}
		w := col.curSource().weight() // known before the pull, so a pull is never undone
		if !r.unitHasRoom(branchIdx, w) {
			return grabbed{}, false
		}
		if h := r.conveyor.assignHook; h != nil {
			h(branchIdx, col, r.taskQueues[branchIdx]) // the slot is handed out here
		}
		fn, pulled := col.curSource().pull()
		if !pulled {
			// Unreachable when eager trimming holds (the head is never exhausted); settle and retry.
			r.settleCollection(branchIdx, col)
			continue
		}
		g := r.startWork(col, branchIdx, fn, w)
		r.settleCollection(branchIdx, col)
		return g, true
	}
}

// startWork accounts one pulled piece of work of weight w on the branch and registers it on the task group. Where
// the weight is charged depends on the kind: work on a lane runs as a child item that holds the lane's start gate
// itself (and gives it up on its first move, or holds it to the end if the lane has no interior nodes); pool work
// cannot travel, so its weight is charged to the scheduling item for the duration. Caller holds mu.
func (r *run) startWork(col *taskCollection, branchIdx int, fn TaskFunc, w int) grabbed {
	g := grabbed{col: col, fn: fn, weight: w}
	if col.branch.isLane() {
		g.child = r.newChildItem(col, w)
	} else {
		g.since = r.occupySlot(col.it, branchIdx, w, col.queuedSince)
	}
	col.group.workStarted()
	if col.hold != nil {
		r.branchStarted(col, branchIdx, true)
	}
	return g
}

// pump starts as many queued pieces of work on the branch as room and queued work allow, spawning one worker per
// started piece (caller holds mu and must broadcast).
func (r *run) pump(branchIdx int) {
	for {
		g, ok := r.grabNext(branchIdx)
		if !ok {
			return
		}
		go r.branchWorker(branchIdx, g)
	}
}

// branchWorker runs one piece of branch work, then keeps going with the next queued piece (possibly another item's)
// and pumps the rest: the room a heavy piece gave back may fit several light ones. Otherwise — nothing queued, the
// head too heavy to fit, or a limit lowered below the current occupancy — the worker exits with its weight released.
//
// Release-on-completion is what makes an item that scheduled more work than a branch's capacity drain through its
// own completions; the limit re-check on reuse (grabNext) is what makes a SetLimit decrease shrink the pool.
func (r *run) branchWorker(branchIdx int, g grabbed) {
	for {
		r.runWork(branchIdx, g)

		r.mu.Lock()
		next, ok := r.grabNext(branchIdx)
		if ok {
			r.pump(branchIdx)
		}
		r.cond.Broadcast()
		r.unlock()
		if !ok {
			return
		}
		g = next
	}
}

// runWork runs one piece of work to completion and accounts its outcome: a child item goes through the full item
// completion (its own background work joined, its slots released, its outcome reported to the task group); pool work
// frees its slot and reports to the task group directly. Not holding mu.
func (r *run) runWork(branchIdx int, g grabbed) {
	if g.child != nil {
		err := g.fn(g.child.ctx)
		r.completeItem(g.child, err, r.workCause(g.child.ctx, err))
		return
	}
	r.mu.Lock()
	ctx := g.col.nonMovableCtx()
	r.unlock()

	err := g.fn(ctx)
	cause := r.workCause(ctx, err) // now, not under mu: a later cancel (its own failure's, in workDone) was not seen

	r.mu.Lock()
	r.releaseSlot(g.col.it, branchIdx, g.weight, g.since, err, cause)
	g.col.group.workDone(err, cause, g.col.branch.start)
	r.cond.Broadcast()
	r.unlock()
}

// releaseStageHold ends the Retain hold h of it, if it is still live, and frees the slot if the item has moved on
// and nothing else keeps it (the same sweep as taskGroup.releaseRetained). Safe from any goroutine, more than once, and
// after the item finished.
func (r *run) releaseStageHold(it *item, h *stageHold) {
	r.mu.Lock()
	defer r.unlock()
	i := slices.Index(it.stageHolds, h)
	if i < 0 {
		return // already released, or dropped when the item finished
	}
	it.stageHolds = slices.Delete(it.stageHolds, i, i+1)
	if r.releaseBelow(it, it.reachedRank) {
		r.cond.Broadcast()
	}
}

// runRetain runs a RetainFor task and settles its task group, which is also what gives back the stage slot the task
// group was holding (see taskGroup.releaseRetained — the same path a retained fan-out's slot takes). Not holding mu
// while the task runs.
func (r *run) runRetain(w *taskGroup, fn TaskFunc) {
	ctx := withRetainTask(w.ctx, w.retainUnit)
	err := fn(ctx)
	cause := r.workCause(ctx, err) // as in runWork

	r.mu.Lock()
	w.workDone(err, cause, w.retainUnit)
	r.cond.Broadcast()
	r.unlock()
}

// setLimit publishes a unit's new capacity and, if a run is active, wakes it so waiting items re-check admission
// (a raise) and a lane re-pumps so queued work starts at once. Lowering is picked up lazily by the admission gate
// (canEnter / pump / the lane worker's pull-next), which stops handing out slots beyond the new limit; work
// already running keeps its slot and finishes normally. A limit below 1 panics.
func (u *unit) setLimit(limit int) {
	if limit < 1 {
		panic(fmt.Errorf("%s.SetLimit(%d): %w: want >= 1", u, limit, errInvalidValue))
	}
	u.storeDial(&u.limit, int64(limit), func(r *run) {
		if u.kind == kindStart && u.branchSeries != nil {
			r.pump(u.index) // a raise may let queued work start now; a lower is a no-op here
		}
	})
}

// storeDial publishes a capacity dial of u and wakes any run so waiters re-check admission (after running then, if
// given, under the run's mu). While a run is live the store happens under its mu: admission is a multi-step decision
// (the predicate, then the choice between the node and its waiting room, then the policy read in takeUnit) that must
// see one value of every dial. The atomics stay for the lock-free reads outside a run (Limit, QueueSize, Backpressure)
// and the store before any run exists.
//
// A run may start (or replace a finished one) between the load of currentRun and the store: its items would then
// park on the old value with nobody to wake them. So the current run is read again after the store, and a run that
// was not the one written under is woken too.
func (u *unit) storeDial(dial *atomic.Int64, v int64, then func(r *run)) {
	wake := func(r *run) {
		r.mu.Lock()
		if then != nil {
			then(r)
		}
		r.cond.Broadcast()
		r.unlock()
	}
	r := u.conveyor.currentRun.Load()
	if r == nil {
		dial.Store(v)
	} else {
		r.mu.Lock()
		dial.Store(v)
		if then != nil {
			then(r)
		}
		r.cond.Broadcast()
		r.unlock()
	}
	if r2 := u.conveyor.currentRun.Load(); r2 != nil && r2 != r {
		wake(r2)
	}
}

// setQueueSize publishes a node's new waiting-room size and wakes any run so items waiting at its door re-check
// admission. Unlike a limit it may be 0, which is what "no waiting room" means; there is no topology to change
// either way, which is why it is safe on a live conveyor.
//
// Both directions are admission-only, exactly as for setLimit: a raise admits waiting items at once — including
// items already blocked at the node's door, which step aside into the new room as soon as this broadcast wakes them
// (see enterUnit) — while a lower (including to 0) leaves the items already in the waiting room alone and stops
// admitting new ones until occupancy has fallen below the new size. A negative size panics.
func (u *unit) setQueueSize(size int) {
	if size < 0 {
		panic(fmt.Errorf("%s.SetQueueSize(%d): %w: want >= 0", u, size, errInvalidValue))
	}
	u.storeDial(&u.queueSize, int64(size), nil)
}

// setBackpressure publishes a fan-out's backpressure mode. Like setQueueSize it changes no topology, so it is safe on
// a live conveyor, and it is admission-only: it never widens or narrows the entry predicate (nothing waiting needs a
// wake-up), and it decides only whether the items admitted from then on open an upstream hold. Items already inside
// were admitted under the mode of their time and existing holds end on their own (see upstreamHold). An unknown mode
// panics.
func (u *unit) setBackpressure(mode FanOutBackpressure) {
	switch mode {
	case BackpressureBalanced, BackpressureBuffered, BackpressureStrict:
	default:
		panic(fmt.Errorf("%s.SetBackpressure(%v): %w: unknown mode", u, mode, errInvalidValue))
	}
	u.storeDial(&u.backpressure, int64(mode), nil)
}

// waitUntil blocks until admissible() reports true or the item may not go on — the call context or the item's own
// context is canceled (see item.cancelCause) — whichever comes first. The caller must hold r.mu; on a nil return the
// lock is still held and admissible() is true, so the caller may mutate before releasing the lock.
func (r *run) waitUntil(ctx context.Context, it *item, admissible func() bool) error {
	if err := it.cancelCause(ctx); err != nil {
		r.dropDormantIfCanceled(it)
		return err
	}
	if admissible() {
		return nil
	}
	// sync.Cond does not wake on context cancellation, so arrange a broadcast when either context is done. AfterFunc
	// runs the callback in its own goroutine (immediately if the context is already done); it blocks on r.mu until
	// we release it in cond.Wait, so the wake-up is never missed. A call context sharing the item context's Done
	// channel (the item's own, or a values-only derivation) is canceled exactly when the item is, so one watcher
	// covers both; any other gets a second watcher on the item's context.
	wake := func() {
		r.mu.Lock()
		r.cond.Broadcast()
		r.unlock()
	}
	stop := context.AfterFunc(ctx, wake)
	defer stop()
	if it.ctx.Done() != ctx.Done() {
		stopItem := context.AfterFunc(it.ctx, wake)
		defer stopItem()
	}
	r.parked++
	defer func() { r.parked-- }()
	for {
		r.wait()
		if err := it.cancelCause(ctx); err != nil {
			r.dropDormantIfCanceled(it)
			return err
		}
		if admissible() {
			return nil
		}
	}
}
