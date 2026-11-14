package conveyor

import (
	"context"
	"time"
)

// item identifies one journey through a series and tracks its position and its outstanding background work. Both
// kinds of journey are items:
//
//   - a root item — one ItemProcessor call, moving through the conveyor's own nodes (scope 0);
//   - a child item — one piece of work on a Lane, moving through the lane's interior nodes (the lane's scope).
//     Its work is charged to the task group that created it, and it shares that task group's cancellation.
//
// All fields are guarded by run.mu (see state.go for the transitions that mutate them), except no/scope/ctx which
// are set once at creation and then read-only.
type item struct {
	// no identifies the conveyor item this journey belongs to, exposed via ItemNoFromContext: a child inherits its
	// parent's number, so the number always answers "which item am I part of". It is NOT used for any ordering
	// decision (the in-flight list carries order) — do not reintroduce no comparisons.
	no int64
	// seq is this item's creation order within the run, over all scopes (run.nextSeq, assigned in run.newItem). It
	// is used for one thing only: placing a collection in a branch queue behind the queued work of older items and
	// ahead of younger ones (see run.insertCollection). The admission gate never reads it — that stays with the
	// in-flight list. no cannot serve here because a lane's children all carry their parent's number, so it does not
	// tell two children apart; seq is unique per item.
	seq int64
	run *run

	// scope is the id of the series this item travels through: 0 for a root item, the lane's scope for a child. It
	// bounds where the item may move: only nodes of the same scope.
	scope int

	// ctx is the context passed to this item's processor (it carries this item handle). A root item's context
	// derives from run.itemsCtx and owns cancel; a child's derives from the context of the fan-out body that created
	// it and has no cancel of its own: its failure cancels that body instead (see run.itemFailed).
	ctx    context.Context
	cancel context.CancelCauseFunc // nil for a child item
	// lane is the branch a child item runs on (nil for a root item), named in its TaskError.
	lane *branch

	// occupied[k] is how many slots this item currently holds in unit k (by index). An item may hold several units
	// at once (a node plus the queue it came through, briefly), and a pool's unit may be held with several slots by
	// one item when it runs several of that item's tasks there.
	occupied []int
	// entered[k] records whether this item has ever entered unit k. It is set on occupy and never cleared, so a
	// node stays "entered once ever" even after the item leaves it. Waiting in front of a node does not count as
	// entering it (see run.takeQueue).
	entered []bool
	// times[k] is when this item took its weight in unit k and when it began to move on from it: the Held and Worked
	// of its ReleasedEvent. nil unless an Observer wants that event.
	times []unitTimes
	// startedAt is when a root item was created, for ItemDoneEvent.Duration.
	startedAt time.Duration
	// body[k] is this item's body state at fan-out k (by unit index): where the item stands with the work it may add
	// there through its own path. bodyNone for every unit that is not a fan-out the item has entered. See bodyState.
	body []bodyState
	// queuedAt is the index of the node this item is currently waiting in front of, or -1 when it is not waiting.
	// A single field suffices because an item can be in at most one waiting room at a time, and only in front of
	// the node it is trying to enter next — which is why the waiting room needs no unit of its own, and so costs
	// nothing per item beyond this int (see the capacity discussion in unit.go).
	queuedAt int
	// maxRank is the highest rank this item has published within its scope (its high-water mark). It only ever
	// increases and drives the ordering gate for the items behind it. A fan-out publishes it at the item's initial
	// batch — the activation of prepared work, else the first Schedule (or leave, or Retain) — not at admission
	// itself, so an item that is inside the node but has not yet scheduled its work still blocks the next item's
	// entry — which is what keeps each branch's work in item order.
	maxRank int
	// reachedRank is the highest rank this item has actually occupied, whether or not it has been published yet. It
	// says where the item *is*, while maxRank says what the items behind it are allowed to see — the two differ only
	// between a fan-out's admission and its first Schedule. Background work uses it to decide whether the item has
	// moved on (see taskGroup.releaseRetained).
	reachedRank int
	// returned is set once the item's processor has returned, before completion waits for its task groups; finished
	// once all its slots are released. Between the two the item is over for its own code but its background work may
	// live.
	returned bool
	finished bool
	// failReported is set once the item's failure has been reported (run.itemFailed), so it is reported once.
	failReported bool
	// untilShutdown is the UntilShutdown context made from ctx itself, cached so repeated calls cost nothing, and
	// its cancel.
	untilShutdown       context.Context
	cancelUntilShutdown context.CancelCauseFunc

	// prev/next link the in-flight items of this scope in creation order (see run.scopeList). prev is the item's
	// binding predecessor for the ordering gate; both are nil once the item is finished (unlinked).
	prev, next *item

	// taskGroups are the background-work handles this item created (a fan-out body, RetainFor). They are joined when
	// the item completes, and the error of one the processor never joined fails the item.
	taskGroups []*taskGroup
	// pending is the item's open body: the work scheduled at the fan-out it currently occupies and has not retained,
	// which the item must see finish before it may leave (see run.joinPending). nil when the item is not in a
	// fan-out, or has handed its work over with FanOut.Retain — that is, whenever no entry of body is bodyOpen.
	pending *taskGroup

	// stageHolds are the slots kept by Retain (on a stage, the starting stage or a lane) whose release has not been
	// called yet. Unlike task groups they are not joined: finishItem drops whatever is left.
	stageHolds []*stageHold

	// defers are the functions registered by Conveyor.Defer, in registration order — on root items only (a lane
	// child's registration goes to its root item). completeItem runs them, last first, once the item is finished (see
	// run.runDefers).
	defers []func(err error)

	// holds are the releases deferred by this item's admissions to Balanced/Strict fan-outs, one per such admission
	// still pending (see upstreamHold). Several can be live at once: a retained body keeps its hold while the item
	// enters the next fan-out, whose admission opens another. Each ends on its own body's progress.
	holds []*upstreamHold

	// dormant is the work this item prepared with FanOut.Schedule for fan-outs of its own scope it has not entered
	// yet, by the fan-out's unit index; nil while nothing is prepared. It is activated as the initial batch when the
	// item enters (see run.activateDormant) and discarded when the item passes the fan-out, returns, or is canceled
	// (see run.dropDormant). It takes no capacity, stands in no queue, and no source of it is pulled before entry.
	dormant map[int]*dormantWork

	// parentGroup is the task group whose work created this child item (nil for a root item). The child's outcome is
	// reported to it.
	parentGroup *taskGroup
}

// dormantWork is what an item prepared for one fan-out before entering it: its claimed tasks, in submission order,
// without the statically-empty ones. Its presence says the initial batch is known: an explicit empty Schedule
// prepares an entry with no tasks, which activates as a known-empty batch (publishes the rank, ends any hold).
type dormantWork struct {
	tasks []Task
}

// bodyState is where an item stands with its body at one fan-out — the work it may add there through its own path
// (the ItemProcessor, or a lane child's callback at an interior fan-out). Recorded per item and fan-out (item.body),
// it drives what the item may still do at that node. It is independent of occupancy: an item may still occupy the
// node with a closed body (a retained task group in flight, a failed leave), or may have moved on.
type bodyState uint8

const (
	// bodyNone: the item has never entered this fan-out.
	bodyNone bodyState = iota
	// bodyOpen: the item is inside and the body may grow through the item's own path.
	bodyOpen
	// bodyClosed: the body was joined when the item left (or tried to), or the item's processor returned. Terminal.
	bodyClosed
	// bodyRetained: the body was handed to the caller with FanOut.Retain. Terminal.
	bodyRetained
)

// asAbort maps the error of an item the conveyor canceled (its context cause is a ShutdownError) to that cause:
// whatever it returns then, e.g. a driver error from a call interrupted mid-way, follows from the cancellation. Any
// other cause (the processor's own error, a lane child's failed body) leaves err as it is. Needs no lock.
func (it *item) asAbort(err error) error {
	if err == nil || isShutdown(err) {
		return err
	}
	if cause := context.Cause(it.ctx); isShutdown(cause) {
		return cause
	}
	return err
}

// cancelCause is why this item may not go on, or nil: its own context's cause first (the item's true status), else
// the call context's (a deadline the caller added), else the shutdown error for an UntilShutdown context once
// shutdown has begun, even before that context's Done channel is closed. Every node method judges cancellation with
// it, so a context with the cancellation stripped (context.WithoutCancel) cannot act for a canceled item. Caller holds
// run.mu.
func (it *item) cancelCause(ctx context.Context) error {
	if err := context.Cause(it.ctx); err != nil {
		return err
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if se := it.run.shutdownErr; se != nil && isUntilShutdown(ctx, it.run) {
		return se
	}
	return nil
}

// hasLiveTaskGroups reports whether any background work of this item is still outstanding. Caller holds run.mu.
func (it *item) hasLiveTaskGroups() bool {
	for _, w := range it.taskGroups {
		if !w.finishedSet {
			return true
		}
	}
	return false
}

// firstUnjoined returns the first task group the processor has not joined (see taskGroup.joined) that has an error
// recorded — a TaskError, or an abort — or nil. Caller holds run.mu.
func (it *item) firstUnjoined() *taskGroup {
	for _, w := range it.taskGroups {
		if !w.joined && w.err != nil {
			return w
		}
	}
	return nil
}

// sealBody ends the item's own path into its open body w: the task group is sealed (finishing now if idle), it is no
// longer pending, and the body state at its node becomes state (bodyClosed on leave/completion, bodyRetained on
// Retain). Only the task group's own running work may add to it from here on. Caller holds run.mu and must broadcast.
func (it *item) sealBody(w *taskGroup, state bodyState) {
	it.pending = nil
	it.body[w.atNode.index] = state
	w.seal()
	if w.hold != nil && !w.rootSubmitted {
		// No root submission ever came: the initial batch closes as empty, which is the milestone. A nonempty batch
		// keeps its hold until its work starts, runs out, or is dropped — sealing does not bypass the backpressure.
		w.run.dischargeHold(it, w.hold)
	}
}

// holdsUnit reports whether an upstream hold of the item protects its slot in unit j. Caller holds run.mu.
func (it *item) holdsUnit(j int) bool {
	for _, h := range it.holds {
		if h.unit == j {
			return true
		}
	}
	return false
}

// stageHold is one Retain of a stage slot, alive until its release is called or the item finishes.
type stageHold struct {
	unit int // the index of the held unit
}

// isRetaining reports whether unit j is kept for this item after it moves on: by a live task group (a RetainFor's stage
// or a FanOut.Retain's node) or by a Retain not yet released. Such a slot must not be taken away when the item moves
// on; it is freed when the work returns or the hold is released. Caller holds run.mu.
func (it *item) isRetaining(j int) bool {
	for _, h := range it.stageHolds {
		if h.unit == j {
			return true
		}
	}
	for _, w := range it.taskGroups {
		if !w.finishedSet && w.retainUnit != nil && w.retainUnit.index == j {
			return true
		}
	}
	return false
}
