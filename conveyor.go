// Package conveyor moves items through an ordered series of nodes, keeping their relative order while managing
// capacity, backpressure, and completion. The path of one item is written as a single function, the ItemProcessor.
//
// Everyday vocabulary:
//   - MoveTo advances the item into a node.
//   - Schedule registers parallel work for a fan-out, before or after entering it.
//   - FanOut.Wait joins the work scheduled so far without leaving the fan-out.
//   - Retain (on a Stage or a FanOut) keeps the node occupied while the item moves on: a stage until the returned
//     release is called, a fan-out until its work is done. Stage.RetainFor does the same for a background task.
//   - TaskGroup.Wait waits for retained work later in the item's path.
//   - Defer runs cleanup once the item and all its work have completed.
//
// Most processors need only MoveTo and Schedule. Adaptive rounds add FanOut.Wait; overlapping work across stages
// adds Retain or RetainFor.
package conveyor

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Conveyor moves items through an ordered series of nodes, preserving their relative order. Create one with New,
// build the nodes, then call Run with an ItemProcessor. The conveyor runs one ItemProcessor per item, each on its own
// goroutine, and handles ordering, capacity, and backpressure between nodes.
//
// A node is either a Stage (AddStage), whose code runs inline in the ItemProcessor, or a FanOut (AddFanOut), where
// the item schedules work onto branches (Pool or Lane) that run it in parallel. An item advances between nodes with
// MoveTo.
//
// Background work started with Stage.RetainFor or FanOut.Retain is represented by a TaskGroup: wait for it with
// TaskGroup.Wait, or select on Finished. Wait returns the work's first error as a TaskError.
type Conveyor interface {
	// AddStage adds a Stage to the end of the conveyor, admitting one item at a time by default. Chain SetLimit and
	// SetQueueSize to adjust its capacity, and pass WithName to name it.
	//
	// It panics if the conveyor is running or has already run.
	AddStage(opts ...NodeOption) Stage

	// AddFanOut adds a FanOut to the end of the conveyor: a node whose work runs in parallel on branches added with
	// AddPool or AddLane. It admits one item at a time by default; chain SetLimit and SetQueueSize to adjust its
	// capacity, and pass WithName to name it.
	//
	// It panics if the conveyor is running or has already run.
	AddFanOut(opts ...NodeOption) FanOut

	// Run starts the conveyor, creating one item per itemProcessor invocation until ctx is canceled or an item
	// fails. It blocks until every in-flight item has finished, then returns what began the shutdown, the first
	// event only:
	//   - an ItemError, if an item failed first. Its Unwrap is the item's own error.
	//   - a ShutdownError, if ctx was canceled first. Its Unwrap is ctx's cancellation cause.
	//   - nil, if neither happened.
	//
	// Tell them apart with a type switch on the returned error. errors.As searches the whole chain, and is for
	// inspecting causes (see RunError).
	//
	// Both are RunErrors. RunError.DrainError tells how the items in flight finished: the first failure among them,
	// or the drain timeout (WithDrainTimeout). To see every failure, log it where it happens (the
	// ItemProcessor, a task, a RetainFor task). Items aborted by the conveyor are not failures and are not
	// reported. ErrConveyorAlreadyRunning is returned as is.
	//
	// An item counts as aborted if it returns an error that is or wraps a ShutdownError (e.g. from a node method,
	// or context.Cause of an UntilShutdown context), or any error after the conveyor canceled it. Any other error
	// is a failure, also one that wraps context.Canceled: for a call canceled through UntilShutdown, return
	// ShutdownCause(pre, err) instead.
	//
	// An item that fails or is aborted cancels all younger items, so no younger item gets past it. Use UntilShutdown
	// to stop items at once when shutdown begins, before their side effects start.
	//
	// Item contexts carry ctx's values (trace spans, loggers), but not its cancellation.
	//
	// Build all nodes before calling Run; the topology is frozen from the first Run on. Run may be called again
	// after it returns, but a concurrent second call returns ErrConveyorAlreadyRunning.
	Run(ctx context.Context, itemProcessor ItemProcessor) error

	// SetItemLimit caps how many items may be in flight across the whole conveyor at once. One item is one
	// ItemProcessor call, from creation to completion (its Defer functions included), so this also bounds the number
	// of worker goroutines. 0 means unlimited, the default; a negative n panics. It returns the conveyor for chaining.
	//
	// It is a global bound on top of the nodes' own limits and does not change any of them.
	//
	// Safe to call at any time, from any goroutine, including on a running conveyor. Lowering it never evicts an item
	// in flight; it only stops new items from being created until the count has fallen below the new limit.
	SetItemLimit(n int) Conveyor

	// ItemLimit returns the current cap on items in flight across the whole conveyor, or 0 if unlimited (the
	// default).
	ItemLimit() int

	// Defer registers fn to run once the item that ctx belongs to has completed: its ItemProcessor has returned and
	// all work it started (tasks, lane children, RetainFor tasks) has finished. Use it to release what this work uses,
	// e.g. a temp file: Go's defer in the ItemProcessor runs too early if the processor returns while a RetainFor task
	// still reads the file, as on an early error return:
	//
	//	path, err := fetchNextDocument(ctx) // saves it to a temp file
	//	if err != nil {
	//		return err
	//	}
	//	c.Defer(ctx, func(error) { os.Remove(path) })
	//	if err := upload.MoveTo(ctx); err != nil {
	//		return err
	//	}
	//	upload.RetainFor(ctx, func(ctx context.Context) error { return storage.Upload(ctx, path) })
	//	if err := index.MoveTo(ctx); err != nil {
	//		return err // the upload may still read the file
	//	}
	//	...
	//
	// fn runs whether the item succeeded, failed or was aborted. err is the item's outcome: nil, its error, or a
	// ShutdownError if the conveyor aborted it. Functions run last registered first, like Go's defer.
	//
	// fn runs after the item has left all nodes, so other items do not wait for it. Do not use nodes in fn, and do not
	// pass the item's context to calls: it is canceled by then. The item counts against SetItemLimit until fn returns,
	// and Run waits for fn, also after the drain timeout, so keep it short.
	//
	// ctx may be the ItemProcessor's or that of any work the item started, e.g. a task that creates a file a later
	// stage reads. fn always runs for the whole item, also when ctx is a lane child's.
	//
	// It panics if fn is nil, if ctx does not belong to an item of this conveyor, or if the item has completed.
	Defer(ctx context.Context, fn func(err error))

	// StartingStage returns the implicit stage every item starts in. The ItemProcessor code before the item's first
	// MoveTo runs in it, one item at a time, and the next item is created only when it is free. It has no MoveTo
	// and its limit is always 1.
	//
	// Use it to match the stage in Observer events, or call Retain / RetainFor to keep its slot after the item moves on: the
	// next item is not created until the hold is released or that work returns.
	//
	// It is named "start" in Observer events and error messages. Pass WithStartingStageName to New for another name.
	StartingStage() RetainableStage

	// DebugUnitOccupants reports, for every unit, exactly which items occupy its body and its waiting room right
	// now. It exists for debugging and visualization; use an Observer for production observability.
	//
	// Safe to call at any time, from any goroutine; outside a run it reports nil.
	DebugUnitOccupants() []UnitOccupants
}

// conveyor is the Conveyor implementation. It is the root series (see builder.go) plus the whole-conveyor state:
// the flat unit list a run is sized from, the scope bookkeeping finalize walks, and the run currently using them.
type conveyor struct {
	// series is the root series; its AddStage / AddFanOut are promoted, satisfying that part of Conveyor.
	*series

	// drainContext is asked for the context that bounds the drain, once a shutdown begins at start (see
	// WithDrainTimeout, WithDrainContext). Nil means in-flight items are left to finish on their own.
	drainContext func(start time.Time, cause error) (context.Context, context.CancelFunc)

	// units is every capacity unit, in creation order; index 0 is the implicit start stage. Immutable after the
	// first Run.
	units []*unit
	// allSeries is every series (the root plus one per branch), used by finalize to assign ranks.
	allSeries []*series
	// scopeUnits[scope] lists the units of that scope, cached at finalize for the release path.
	scopeUnits [][]*unit
	// nextScope is the last scope id handed out (the root series is 0).
	nextScope int

	runMu     sync.Mutex // guards isRunning, finalized and topology mutation
	isRunning bool
	finalized bool // set once ranks are assigned (finalize); the topology is frozen thereafter

	// currentRun points at the active run for the duration of a Run call (nil otherwise). It backs
	// DebugUnitOccupants and lets a unit reach the live run (e.g. to wake waiters after a SetLimit). It is an atomic pointer so
	// concurrent readers never see a torn value.
	currentRun atomic.Pointer[run]

	// itemLimit caps how many items may be in flight across the whole conveyor at once — the root items a
	// worker drives from creation to completion (see run.worker), so this is also a cap on live workers. 0 means
	// unlimited, the default. Atomic because SetItemLimit may change it from any goroutine while a run is
	// active; every read otherwise happens under run.mu (see run.hasItemsRoom).
	itemLimit atomic.Int64

	// obs is the merged hooks of every WithObserver option, nil if there is none. Immutable after New.
	obs *observers

	// assignHook, when set by an in-package test before Run, observes every hand-out of a branch slot (see
	// run.grabNext). Nil in production; read without a lock, so it must be set before Run and never changed during
	// one.
	assignHook func(branchIdx int, col *taskCollection, queue []*taskCollection)
	// watchHook, when set by an in-package test before Run, counts the watches UntilShutdown contexts keep on the
	// shutdown: +1 when one is registered, -1 when a done context removes it (see run.newUntilShutdown). Nil in
	// production; read without a lock, so it must be set before Run and never changed during one.
	watchHook func(delta int)
}

// Option configures a Conveyor at creation. See New, WithDrainTimeout, WithDrainContext, WithObserver and
// WithStartingStageName.
type Option func(c *conveyor)

// DrainContextFunc produces the context that bounds the drain of a shutdown. cause is the first item error,
// or the Run context's cancellation cause, whichever began the shutdown. See WithDrainContext.
type DrainContextFunc func(cause error) (context.Context, context.CancelFunc)

// WithDrainTimeout lets in-flight items run for d after a shutdown begins (the Run context is canceled, or an
// ItemProcessor fails), then cancels their contexts. d <= 0 cancels them at once.
//
// Without this option or WithDrainContext, items are left to finish on their own. Of the two options, the last
// one wins.
func WithDrainTimeout(d time.Duration) Option {
	return func(c *conveyor) {
		// Counted from the moment shutdown begins, not from when the watcher gets to it.
		c.drainContext = func(start time.Time, _ error) (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), start.Add(d))
		}
	}
}

// WithDrainContext bounds how long items may keep running after a shutdown begins (the Run context is canceled,
// or an ItemProcessor fails). Once shutdown starts, f is asked for a context; when that context is done, every
// in-flight item's context is canceled. f is called once per shutdown, before Run returns, even if all items have
// finished by then.
//
//	return context.WithTimeout(context.Background(), 30*time.Second) // a drain timeout, then cancel
//	return alreadyDoneCtx, nil                                       // cancel in-flight items at once
//	return nil, nil                                                  // no limit: leave them to finish
//
// Without this option or WithDrainTimeout, items are left to finish on their own. Of the two options, the last one
// wins.
func WithDrainContext(f DrainContextFunc) Option {
	return func(c *conveyor) {
		if f == nil {
			c.drainContext = nil
			return
		}
		c.drainContext = func(_ time.Time, cause error) (context.Context, context.CancelFunc) { return f(cause) }
	}
}

// WithStartingStageName names the conveyor's starting stage (see Conveyor.StartingStage) in Observer events and error
// messages, for example "read" when the code before the first MoveTo reads the next batch. Without it, or with an
// empty name, the stage is named "start".
func WithStartingStageName(name string) Option {
	return func(c *conveyor) { c.units[0].owner = startOwner{name: name} }
}

// New creates a conveyor with no nodes: add them with AddStage and AddFanOut, then call Run.
func New(options ...Option) Conveyor {
	c := &conveyor{}
	root := &series{conveyor: c, id: 0}
	c.series = root
	c.allSeries = []*series{root}
	// The implicit start stage: rank 0 of the root series, limit 1, so one item at a time is created. Built before the
	// options run, so WithStartingStageName can rename it.
	start := &unit{conveyor: c, owner: startOwner{}, kind: kindStart, index: 0}
	start.limit.Store(1)
	c.units = []*unit{start}
	root.start = start
	for _, opt := range options {
		opt(c)
	}
	return c
}

// SetItemLimit caps the items in flight across the whole conveyor (see the Conveyor interface).
func (c *conveyor) SetItemLimit(n int) Conveyor {
	if n < 0 {
		panic(fmt.Errorf("SetItemLimit(%d): %w: want >= 0", n, errInvalidValue))
	}
	c.itemLimit.Store(int64(n))
	if r := c.currentRun.Load(); r != nil {
		r.mu.Lock()
		r.cond.Broadcast() // wake the standby worker so a raise is picked up at once
		r.unlock()
	}
	return c
}

func (c *conveyor) ItemLimit() int { return int(c.itemLimit.Load()) }

// startOwner names the implicit start stage in Observer events and error messages: the WithStartingStageName name,
// or "start".
type startOwner struct{ name string }

func (o startOwner) String() string {
	if o.name != "" {
		return o.name
	}
	return "start"
}

// Defer registers fn on the root item ctx acts for (see the Conveyor interface): the item ctx carries, or for a lane
// child the root item at the end of its owner chain (a child's owner is the item whose task group it runs in). Work
// running with ctx keeps that root item from completing, so fn is always registered before completeItem takes the
// list; a finished one means a goroutine that outlived its item.
func (c *conveyor) Defer(ctx context.Context, fn func(err error)) {
	if fn == nil {
		panic(fmt.Errorf("Defer: %w", errNilTaskFunc))
	}
	it, err := itemFromContext(ctx)
	if err != nil {
		// No item to run fn for, and no error to return: a silent no-op would lose the cleanup.
		panic(fmt.Errorf("Defer: %w", err))
	}
	c.validateItemConveyor(it)
	r := it.run
	r.mu.Lock()
	defer r.unlock()
	for it.parentGroup != nil {
		it = it.parentGroup.it
	}
	if it.finished {
		panic(fmt.Errorf("Defer: %w", ErrStaleContext))
	}
	it.defers = append(it.defers, fn)
}

// StartingStage hands out the handle of the implicit start stage (see the Conveyor interface).
func (c *conveyor) StartingStage() RetainableStage { return startHandle{c.units[0]} }

// startHandle is the public handle of the implicit start stage. It is a value, so handles of one conveyor compare
// equal (to match the Unit of an Observer event).
type startHandle struct{ u *unit }

func (h startHandle) String() string { return h.u.String() }
func (h startHandle) unit() *unit    { return h.u }

// Retain keeps the start stage's slot until the returned release is called (see the RetainableStage interface).
func (h startHandle) Retain(ctx context.Context) func() {
	return h.u.conveyor.retain(ctx, h.u)
}

// RetainFor hands the start stage's slot to a background operation (see the RetainableStage interface).
func (h startHandle) RetainFor(ctx context.Context, fn TaskFunc) TaskGroup {
	return h.u.conveyor.retainFor(ctx, h.u, fn)
}

// validateUnit panics if u is not a unit of this conveyor — a handle from another conveyor, or a zero handle.
func (c *conveyor) validateUnit(u *unit) {
	if u == nil {
		panic(fmt.Errorf("nil node handle: %w", errInvalidUnit))
	}
	if u.index < 0 || u.index >= len(c.units) || c.units[u.index] != u {
		panic(fmt.Errorf("%s does not belong to this conveyor: %w", u, errInvalidUnit))
	}
}

// validateItemConveyor panics if the item does not belong to this conveyor — a node handle used with an
// ItemProcessor context from a different conveyor. It must be called (before indexing the item by a unit's
// index) whenever a handle from this conveyor is combined with an item resolved from a context, since
// validateUnit only proves the handle belongs to its own conveyor, not that it matches the acting item.
func (c *conveyor) validateItemConveyor(it *item) {
	if it.run.conveyor != c {
		panic(fmt.Errorf("context of an item from a different conveyor used with a node of this one: %w", errInvalidUnit))
	}
}

// validateScope panics if the acting item cannot use u because u lives in a different part of the topology: a child
// item running inside a lane may only use that lane's own nodes, and an item of the root series may not reach into a
// lane. Both are wiring mistakes with no benign occurrence. verb names the refused call ("move to", "wait at", ...).
func (c *conveyor) validateScope(it *item, verb string, u *unit) {
	if it.scope != u.scope {
		panic(fmt.Errorf("cannot %s %s: it belongs to %s, but this item runs in %s: %w",
			verb, u, c.scopeName(u.scope), c.scopeName(it.scope), errWrongScope))
	}
}

// scopeName describes a scope for error messages: the root series or the lane that owns it.
func (c *conveyor) scopeName(scope int) string {
	if scope == 0 {
		return "the conveyor"
	}
	for _, s := range c.allSeries {
		if s.id == scope {
			return s.start.String()
		}
	}
	return fmt.Sprintf("scope %d", scope)
}

// describeRank names whatever occupies rank r in scope, for panic messages. Every node owns two ranks, so r may
// also be a node's reserved waiting-room rank (see unit.queueRank).
func (c *conveyor) describeRank(scope, r int) string {
	for _, u := range c.units {
		if u.scope != scope {
			continue
		}
		switch r {
		case u.rank:
			return u.String()
		case u.queueRank():
			return u.queueName()
		}
	}
	return fmt.Sprintf("rank %d", r)
}
