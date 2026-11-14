package conveyor

import (
	"context"
	"sync"
	"time"
)

// Observer receives the events of a conveyor's runs, for metrics. Set the hooks you need and pass it to New with
// WithObserver; a nil hook costs nothing.
//
// Hooks are called with no internal lock held, on the goroutine that caused the event, right after the state change.
// So a hook may call the conveyor (SetLimit, Limit, DebugUnitOccupants). A slow hook works like slow code in the item
// or task that caused the event: the items behind it wait where the order requires (a slow ItemStarted hook delays
// the creation of the next item), and the rest of the conveyor goes on. Run returns only after every hook has, so a
// hook that never returns keeps Run from returning.
//
// Hooks must be safe for concurrent use. They must not panic and must not call runtime.Goexit (so no t.FailNow or
// t.Fatal in a test): many events are delivered on the conveyor's own goroutines, where a panic ends the program.
//
// Events of one goroutine arrive in order. Events of different goroutines may arrive in any order, so every event
// carries both the change and the level right after it, read under the lock:
//   - the max or min of the levels is exact in any order;
//   - the sum of the changes is exact once all events have arrived.
//
// No event is dropped, and every event of a run is delivered before Run returns. By then every OccupiedEvent has its
// ReleasedEvent, every Queued its Dequeued and every ItemStartedEvent its ItemDoneEvent, so the sums are back at 0.
type Observer struct {
	// ItemStarted is called when an item is created.
	ItemStarted func(ItemStartedEvent)
	// ItemDone is called when an item has completed and its Defer functions have returned.
	ItemDone func(ItemDoneEvent)
	// Queued is called when work starts to wait in front of a node: an item steps into a waiting room, or a Schedule
	// call puts work in a branch's queue.
	Queued func(QueueEvent)
	// Dequeued is called when that work stops waiting: it was admitted, handed out, canceled or dropped.
	Dequeued func(QueueEvent)
	// Occupied is called when weight is taken in a node: an item enters it, or a task starts on a branch.
	Occupied func(OccupiedEvent)
	// Released is called when weight is given back.
	Released func(ReleasedEvent)
	// WorkersChanged is called when a worker goroutine of the conveyor's own items is started or exits. A start is
	// reported together with the ItemStarted of the item whose creation caused it.
	WorkersChanged func(WorkersEvent)
}

// ItemStartedEvent reports a new item: one ItemProcessor call. Lane children are not items here; their work shows up
// as the lane's occupancy.
type ItemStartedEvent struct {
	InFlight int // items in flight right after the event
}

// ItemDoneEvent reports a completed item.
type ItemDoneEvent struct {
	InFlight int           // items in flight right after the event
	Duration time.Duration // from the item's creation, Defer functions included
	Err      error         // the item's outcome: nil, its error, or a ShutdownError if the conveyor aborted it
}

// QueueEvent reports a change of what waits in front of a node. For a stage or a fan-out the entries are items in
// its waiting room (under Balanced or Strict, possibly an item already admitted to the fan-out from that room). For a
// branch they are submissions whose tasks are not all handed out yet: one per Schedule call after entry, and one for
// all calls before entry together. A branch's backlog is not bounded by its fan-out's limit.
type QueueEvent struct {
	Unit   Unit
	Queued int // entries waiting in front of the node right after the event
}

// OccupiedEvent reports weight taken in a node, in weight units: an item or a task counts 1, or its WithWeight.
type OccupiedEvent struct {
	Unit     Unit
	Weight   int // the weight taken
	Occupied int // the node's weight in use right after the event; compare with the node's Limit
	// Waited is how long the entry waited: for an item, from the MoveTo call (after its fan-out work, if any, has
	// finished) until it was admitted, the waiting room included; for a task, from the moment its submission was queued
	// on the branch until the task started. 0 for the starting stage.
	Waited time.Duration
}

// ReleasedEvent reports weight given back to a node.
//
// A weight is held while an item runs the node's code or has work outstanding there, while Retain, RetainFor or
// FanOut.Retain keeps it after the item moved on, and while an item admitted to a Balanced or Strict fan-out still
// keeps the previous node's slot (see FanOutBackpressure). So Occupied may include items that are already in the next
// node, and may exceed the limit when an entry heavier than the limit was admitted alone.
type ReleasedEvent struct {
	Unit     Unit
	Weight   int           // the weight given back
	Occupied int           // the node's weight in use right after the event
	Held     time.Duration // how long this weight was held
	// Worked is the part of Held until the item began the move that took it out of the node: the call to MoveTo or
	// TryMoveTo that succeeded. Out of a fan-out, MoveTo first waits for the item's work there; that wait is Worked
	// too. The rest of Held is the time the weight was kept after that: the item waited for room in the next node, a
	// Balanced or Strict fan-out held it, or Retain, RetainFor or FanOut.Retain kept it (work they run after the item
	// moved on is not in Worked). Worked equals Held if the item did not move on: in the node it ended in, and for a
	// pool task. The wait of a failed MoveTo counts as Worked.
	Worked time.Duration
	// Err is the outcome of the work that ended in this node: in the node the item ended in, the item's outcome (as in
	// ItemDoneEvent; for lane work, the task's outcome); for a pool task, the error it returned. nil for a node the
	// item moved on from. An item that ends while it waits in a waiting room ends in no node.
	Err error
	// Cause is why the context of the work was canceled, if it was when the work ended with Err: the TaskError of the
	// first failed task at the fan-out the work belongs to (or at one around it, for work inside a lane), the item's
	// error if the item failed while the work ran, or a ShutdownError if the conveyor aborted the item. A non-nil Cause
	// means Err may only follow from the cancellation (a call cut mid-way can return any error), so count it apart from
	// the node's own failures; Err is kept as is. If Err is the error of tasks the item or the lane work did not join,
	// Cause is the Cause of the failed task. If Err is a ShutdownError, Cause equals it. nil when Err is nil, and for
	// the error an item returned, in the node it ended in.
	Cause error
}

// WorkersEvent reports a change of the number of worker goroutines that run the conveyor's own items. Lane children
// and pool tasks run on other goroutines: see the branch's OccupiedEvent.
type WorkersEvent struct {
	Delta int // +1 or -1
	Live  int // worker goroutines right after the event
}

// WithObserver adds an Observer to the conveyor. The hooks are copied, so a later change of o has no effect. Pass
// the option several times to add several observers: for each event their hooks run in option order. If a hook
// panics, the other hooks still get that event and the events recorded with it, and then the panic goes on: to the
// caller of the node method that caused the event, or, on a goroutine of the conveyor, to the end of the program.
func WithObserver(o Observer) Option {
	return func(c *conveyor) {
		if c.obs == nil {
			c.obs = &observers{}
		}
		c.obs.add(o)
	}
}

// observers is the merged hook lists of every WithObserver option, one list per hook, in option order. Built by New
// and immutable from then on.
type observers struct {
	itemStarted []func(ItemStartedEvent)
	itemDone    []func(ItemDoneEvent)
	queued      []func(QueueEvent)
	dequeued    []func(QueueEvent)
	occupied    []func(OccupiedEvent)
	released    []func(ReleasedEvent)
	workers     []func(WorkersEvent)

	// timed says some hook gets a duration, so the run must read the clock (see run.obsNow).
	timed bool
}

func (o *observers) add(ob Observer) {
	if ob.ItemStarted != nil {
		o.itemStarted = append(o.itemStarted, ob.ItemStarted)
	}
	if ob.ItemDone != nil {
		o.itemDone = append(o.itemDone, ob.ItemDone)
	}
	if ob.Queued != nil {
		o.queued = append(o.queued, ob.Queued)
	}
	if ob.Dequeued != nil {
		o.dequeued = append(o.dequeued, ob.Dequeued)
	}
	if ob.Occupied != nil {
		o.occupied = append(o.occupied, ob.Occupied)
	}
	if ob.Released != nil {
		o.released = append(o.released, ob.Released)
	}
	if ob.WorkersChanged != nil {
		o.workers = append(o.workers, ob.WorkersChanged)
	}
	o.timed = len(o.itemDone)+len(o.occupied)+len(o.released) > 0
}

// obsKind says which hook list an obsEvent goes to.
type obsKind uint8

const (
	obsItemStarted obsKind = iota
	obsItemDone
	obsQueued
	obsDequeued
	obsOccupied
	obsReleased
	obsWorkers
)

// obsEvent is one recorded event, in the compact form kept under run.mu until the lock is released.
type obsEvent struct {
	kind  obsKind
	unit  *unit         // the node, for the queue and occupancy kinds
	delta int           // the weight taken or given back, or the worker delta
	level int           // the counter right after the change
	dur   time.Duration // Waited, Held or Duration
	work  time.Duration // Worked (obsReleased)
	err   error         // the outcome (obsItemDone, obsReleased)
	cause error         // Cause (obsReleased)
}

// eventBuf holds the events of one lock hold. Buffers are pooled, so recording an event costs no allocation.
type eventBuf struct {
	evs []obsEvent
}

// maxPooledEvents bounds the buffer a burst may leave in the pool.
const maxPooledEvents = 1024

var eventBufPool = sync.Pool{New: func() any { return new(eventBuf) }}

// record appends e to the events of the current lock hold; unlock delivers them. Caller holds mu and has checked that
// a hook wants e.
func (r *run) record(e obsEvent) {
	if r.events == nil {
		r.events = eventBufPool.Get().(*eventBuf)
	}
	r.events.evs = append(r.events.evs, e)
}

// obsNow is the run's clock for event durations: the time since the run began, or 0 when no hook wants a duration.
func (r *run) obsNow() time.Duration {
	if r.obs == nil || !r.obs.timed {
		return 0
	}
	return time.Since(r.obsBase)
}

// unlock releases mu and then delivers the events recorded under it, on this goroutine. Every release of mu goes
// through it (or through wait), so a goroutine delivers exactly its own events, in order, with no lock held.
func (r *run) unlock() {
	b := r.events
	if b == nil {
		r.mu.Unlock()
		return
	}
	r.events = nil
	r.delivering.Add(1) // under mu, so Run cannot miss a delivery that is about to begin (see waitDelivered)
	r.mu.Unlock()
	r.deliver(b)
}

// flush delivers the events recorded so far, releasing mu for the delivery. Caller holds mu; it is held again on
// return, also when a hook panics: the caller's deferred unlock must find it locked.
func (r *run) flush() {
	if r.events == nil {
		return
	}
	defer r.mu.Lock()
	r.unlock()
}

// wait is cond.Wait for a caller that may have recorded events: sync.Cond releases mu without delivering, so pending
// events are delivered first and the call returns without waiting, like a spurious wake-up. Every caller re-checks
// its condition in a loop. Caller holds mu; it is held again on return.
func (r *run) wait() {
	if r.events != nil {
		r.flush()
		return
	}
	r.cond.Wait()
}

// deliver calls the hooks for the events of b and recycles it. Not holding mu.
func (r *run) deliver(b *eventBuf) {
	defer r.delivered(b) // also when a hook panics
	var pos obsPos
	r.obs.deliver(b.evs, &pos)
}

func (r *run) delivered(b *eventBuf) {
	if cap(b.evs) <= maxPooledEvents {
		clear(b.evs) // drop the unit and error references
		b.evs = b.evs[:0]
		eventBufPool.Put(b)
	}
	if r.delivering.Add(-1) == 0 && r.draining.Load() {
		select {
		case r.deliveredCh <- struct{}{}:
		default:
		}
	}
}

// waitDelivered blocks until no delivery is in progress. Run calls it once its workers are gone: from then on nothing
// records events, so every event of the run has reached its hooks when it returns.
func (r *run) waitDelivered() {
	r.draining.Store(true)
	for r.delivering.Load() > 0 {
		<-r.deliveredCh
	}
}

// obsPos is how far a delivery has got: the event, and the hook of that event's list to call next.
type obsPos struct {
	ev, hook int
}

// deliver calls the hooks for evs from pos on. If a hook panics, the remaining hooks and events are still delivered,
// and then the first panic goes on: a lost event would leave an observer's sums wrong forever. The panic is raised
// again from here, so its stack trace does not show the hook. A hook that calls runtime.Goexit is handled the same
// way, and the goroutine then goes on exiting.
func (o *observers) deliver(evs []obsEvent, pos *obsPos) {
	done := false
	defer func() {
		if done {
			return
		}
		p := recover() // nil: the hook called runtime.Goexit
		pos.hook++     // past the hook that did not return
		func() {
			defer func() { _ = recover() }() // a later panic is dropped: the first one is reported
			o.deliver(evs, pos)
		}()
		if p != nil {
			panic(p)
		}
	}()
	for ; pos.ev < len(evs); pos.ev, pos.hook = pos.ev+1, 0 {
		e := &evs[pos.ev]
		switch e.kind {
		case obsItemStarted:
			pub := ItemStartedEvent{InFlight: e.level}
			for ; pos.hook < len(o.itemStarted); pos.hook++ {
				o.itemStarted[pos.hook](pub)
			}
		case obsItemDone:
			pub := ItemDoneEvent{InFlight: e.level, Duration: e.dur, Err: e.err}
			for ; pos.hook < len(o.itemDone); pos.hook++ {
				o.itemDone[pos.hook](pub)
			}
		case obsQueued:
			pub := QueueEvent{Unit: e.unit.handle(), Queued: e.level}
			for ; pos.hook < len(o.queued); pos.hook++ {
				o.queued[pos.hook](pub)
			}
		case obsDequeued:
			pub := QueueEvent{Unit: e.unit.handle(), Queued: e.level}
			for ; pos.hook < len(o.dequeued); pos.hook++ {
				o.dequeued[pos.hook](pub)
			}
		case obsOccupied:
			pub := OccupiedEvent{Unit: e.unit.handle(), Weight: e.delta, Occupied: e.level, Waited: e.dur}
			for ; pos.hook < len(o.occupied); pos.hook++ {
				o.occupied[pos.hook](pub)
			}
		case obsReleased:
			pub := ReleasedEvent{
				Unit: e.unit.handle(), Weight: e.delta, Occupied: e.level, Held: e.dur, Worked: e.work, Err: e.err,
				Cause: e.cause,
			}
			for ; pos.hook < len(o.released); pos.hook++ {
				o.released[pos.hook](pub)
			}
		case obsWorkers:
			pub := WorkersEvent{Delta: e.delta, Live: e.level}
			for ; pos.hook < len(o.workers); pos.hook++ {
				o.workers[pos.hook](pub)
			}
		}
	}
	done = true
}

// --- recording (all called under run.mu) ---

// noWait is the waitFrom of an entry that did not wait (see run.occupy).
const noWait time.Duration = -1

// notLeft is the left of a unitTimes whose item has not moved on from the unit.
const notLeft time.Duration = -1

// unitTimes is when an item took its weight in a unit (an addOccupied reading) and when it began the move that took
// it out of the unit, or notLeft.
type unitTimes struct {
	since, left time.Duration
}

// addQueued changes what waits in front of unit j by delta (+1 or -1). All changes of run.queued funnel through here.
func (r *run) addQueued(j, delta int) {
	r.queued[j] += delta
	o := r.obs
	if o == nil {
		return
	}
	if delta > 0 && len(o.queued) > 0 {
		r.record(obsEvent{kind: obsQueued, unit: r.conveyor.units[j], level: r.queued[j]})
	} else if delta < 0 && len(o.dequeued) > 0 {
		r.record(obsEvent{kind: obsDequeued, unit: r.conveyor.units[j], level: r.queued[j]})
	}
}

// addOccupied takes weight w in unit j and returns the clock reading, for the Held of the release. waitFrom is when
// the entry began to wait (an obsNow reading), or noWait.
func (r *run) addOccupied(j, w int, waitFrom time.Duration) time.Duration {
	r.occupancy[j] += w
	o := r.obs
	if o == nil {
		return 0
	}
	now := r.obsNow()
	if len(o.occupied) > 0 {
		var waited time.Duration
		if waitFrom != noWait {
			waited = now - waitFrom
		}
		r.record(obsEvent{kind: obsOccupied, unit: r.conveyor.units[j], delta: w, level: r.occupancy[j], dur: waited})
	}
	return now
}

// addReleased gives weight w of unit j back. t.since is what addOccupied returned for that weight; err is the outcome
// of what ended there and cause the cause of its context (see run.workCause), both nil if the item moved on (t.left
// is set). cause without err is dropped, and an abort is its own cause.
func (r *run) addReleased(j, w int, t unitTimes, err, cause error) {
	r.occupancy[j] -= w
	if r.wantsReleased() {
		held := r.obsNow() - t.since
		worked := held
		if t.left != notLeft {
			worked, err = t.left-t.since, nil
		}
		if err == nil {
			cause = nil
		} else if isShutdown(err) {
			cause = err
		}
		r.record(obsEvent{
			kind: obsReleased, unit: r.conveyor.units[j], delta: w, level: r.occupancy[j], dur: held, work: worked,
			err: err, cause: cause,
		})
	}
}

// wantsReleased reports whether a Released hook is set. Needs no lock.
func (r *run) wantsReleased() bool { return r.obs != nil && len(r.obs.released) > 0 }

// workCause is the cause of ctx, the context of work that has just returned err, for ReleasedEvent.Cause: nil if err
// is nil or no Released hook is set. Read it before the conveyor reacts to the end of the work: the work's own
// failure cancels ctx with its TaskError (see taskGroup.recordErr, run.itemFailed). Needs no lock.
func (r *run) workCause(ctx context.Context, err error) error {
	if err == nil || !r.wantsReleased() {
		return nil
	}
	return context.Cause(ctx)
}

// addInFlight counts a root item in (delta +1) or out (-1, with its outcome err).
func (r *run) addInFlight(it *item, delta int, err error) {
	r.inFlight += delta
	o := r.obs
	if o == nil {
		return
	}
	if delta > 0 {
		it.startedAt = r.obsNow()
		if len(o.itemStarted) > 0 {
			r.record(obsEvent{kind: obsItemStarted, level: r.inFlight})
		}
	} else if len(o.itemDone) > 0 {
		r.record(obsEvent{kind: obsItemDone, level: r.inFlight, dur: r.obsNow() - it.startedAt, err: err})
	}
}

// addWorkers counts a worker goroutine in or out.
func (r *run) addWorkers(delta int) {
	r.liveWorkers += delta
	if o := r.obs; o != nil && len(o.workers) > 0 {
		r.record(obsEvent{kind: obsWorkers, delta: delta, level: r.liveWorkers})
	}
}
