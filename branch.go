package conveyor

import (
	"context"
	"fmt"
)

// This file holds the two kinds of branch a FanOut fans out to, and the one implementation behind both.
//
// A branch is where a fan-out's work runs. Both kinds own exactly one unit — the branch's own start gate — and both
// are built with the same task constructors (the Branch interface). They differ in one thing: whether the work runs
// as child items.
//
//	kind                    interior nodes   what a slot means           capacity
//	---------------------   --------------   -------------------------   -------------------------------------
//	Pool (FanOut.AddPool)   never            a task running              SetLimit(n): weight n of tasks at once
//	Lane (FanOut.AddLane)   any number       a child not yet moved on    always 1 (like the conveyor's start)
//
// The runtime asks branch.isLane and charges the slot to a fresh child item or to the scheduling item accordingly
// (see run.startWork). AddPool and AddLane build the same branch and hand back a different handle (poolHandle,
// laneHandle), which exposes just the methods of its kind, so a type assertion to the other kind fails.
// A Lane left without nodes still runs its work as child items: each one runs and finishes in the entrance, like a
// root item of a conveyor with no nodes.
//
// Pool and Lane do not embed Branch. They spell out the constructors, so that every method carries the wording of
// its own kind and gets its own godoc anchor. They still satisfy Branch, because their method sets contain it.

// Branch is what a FanOut's work is scheduled on: a Pool or a Lane. Both satisfy it. It is the task-construction
// surface the two share, for code that builds work without caring which kind it got.
//
// FanOut.Branches returns them in creation order. Type-assert to Pool or Lane for the kind's own methods.
type Branch interface {
	Unit

	// NewTask creates a task of one callback — one slot's worth of work on this branch, or WithWeight(w) slots'
	// worth. A nil fn panics.
	NewTask(fn TaskFunc, opts ...TaskOption) Task

	// NewTasks creates a task of count independent callbacks fn(ctx, 0)..fn(ctx, count-1), each one slot's worth
	// of work on this branch, or WithWeight(w) slots' worth. A count of 0 yields a no-op task. A negative count
	// panics, and so does a nil fn with count > 0.
	NewTasks(count int, fn func(ctx context.Context, index int) error, opts ...TaskOption) Task
}

// Pool is a single-step branch of a FanOut's work: a task runs on the slot it was given and is done. SetLimit(n)
// bounds how many of its tasks run at once: n tasks of weight 1, or fewer heavier ones (WithWeight).
//
// A pool task cannot move or wait: calling MoveTo or Wait with its context panics. Use a Lane for a branch whose
// work is a multi-step path. The one node method a pool task may call is Schedule of the pool's own fan-out, to add
// follow-up work before the task returns.
//
// Work is queued per branch by item age: a free slot never goes to a younger item's work while an older item has
// work queued there, also when the older item's next task is too heavy to fit yet. Work that has started is never
// taken back.
type Pool interface {
	Unit

	// SetLimit sets the total weight of this pool's tasks that may run at once (default 1; a task weighs 1 unless
	// created with WithWeight), and returns the pool for chaining. An empty pool runs a task heavier than the limit
	// alone. A limit below 1 panics.
	//
	// Safe to call at any time, from any goroutine, including on a running conveyor.
	SetLimit(limit int) Pool

	// Limit returns the total weight of this pool's tasks that may run at once.
	Limit() int

	// NewTask creates a task of one callback — one slot's worth of work on this pool, or WithWeight(w) slots' worth.
	// A nil fn panics.
	NewTask(fn TaskFunc, opts ...TaskOption) Task

	// NewTasks creates a task of count independent callbacks fn(ctx, 0)..fn(ctx, count-1), each one slot's worth
	// of work on this pool, built lazily as slots free up. WithWeight(w) gives every callback the weight w; for
	// different weights create one NewTask per callback. A count of 0 yields a no-op task. A negative count panics,
	// and so does a nil fn with count > 0.
	NewTasks(count int, fn func(ctx context.Context, index int) error, opts ...TaskOption) Task
}

// Lane is a branch of a FanOut's work that is a pipeline in its own right: it has interior nodes (AddStage,
// AddFanOut), and each piece of scheduled work runs as a child item travelling them with the same MoveTo an
// ItemProcessor uses on the conveyor.
//
// A lane's entrance admits one child at a time (there is no SetLimit), so its parallelism comes from the interior
// stages' own limits. Children are created in queue order (item age, then Schedule order) and enter the interior
// nodes in that order. A child may Schedule more work at the fan-out its lane belongs to, before its callback
// returns. A child's context is canceled with the other tasks of its body, and a child that fails (its callback or
// its own tasks) fails the body, like a pool task error (see FanOut).
//
// The lane's entrance is the starting stage of each child: the callback code before the child's first MoveTo runs
// in it. A lane with no interior nodes is legal: each child runs and finishes in the entrance. Retain hands the
// entrance slot to background work, so the child moves on but the lane creates no next child until that work
// returns. Only a child of this lane may call it.
type Lane interface {
	RetainableStage

	// AddStage adds an interior Stage to this lane. Chain SetLimit to let several children run its code at once.
	AddStage(opts ...NodeOption) Stage

	// AddFanOut adds an interior FanOut to this lane, so a child item may itself scatter work onto its own
	// branches.
	AddFanOut(opts ...NodeOption) FanOut

	// NewTask creates a task of one callback — one child journey through this lane. A nil fn panics.
	//
	// WithWeight sets the child's weight at the lane's entrance only. The entrance admits one child at a time, so
	// it does not change admission there. To weigh the child in the lane's stages, pass WithWeight to its MoveTo.
	NewTask(fn TaskFunc, opts ...TaskOption) Task

	// NewTasks creates a task of count independent callbacks fn(ctx, 0)..fn(ctx, count-1), each one child journey
	// through this lane, admitted in index order. A count of 0 yields a no-op task. A negative count panics, and
	// so does a nil fn with count > 0.
	//
	// The ctx each callback receives is the child's own — pass it to the lane's stages, not the item's. WithWeight
	// applies to every child as in NewTask: at the lane's entrance only.
	NewTasks(count int, fn func(ctx context.Context, index int) error, opts ...TaskOption) Task
}

// branch is the implementation behind both Pool and Lane: a series whose start gate is the branch's own unit. The
// kind decides the public handle and whether the work runs as child items (lane).
type branch struct {
	*series // the branch's own interior series; series.start is the branch's unit. Always empty for a pool.

	fanout *fanOut
	handle Branch // the *poolHandle or *laneHandle handed out for this branch
	name   string // optional user-given name (WithName); empty -> positional in String
	no     int    // 1-based position among its fan-out's branches, for the positional name
}

// String returns the branch's name, or its positional name after its fan-out ("exports.2", "fan-out 3.1"). Pools and
// lanes share one numbering sequence, since a fan-out's branches are one list.
func (b *branch) String() string {
	if b.name != "" {
		return b.name
	}
	return fmt.Sprintf("%s.%d", b.fanout, b.no)
}

// isLane reports whether the branch was built by AddLane: its work runs as child items, even with no interior nodes.
// A pool's work runs as plain tasks charged to the scheduling item (see run.startWork).
func (b *branch) isLane() bool {
	_, ok := b.handle.(*laneHandle)
	return ok
}

func (b *branch) NewTask(fn TaskFunc, opts ...TaskOption) Task {
	if fn == nil {
		panic(fmt.Errorf("%s.NewTask: %w", b, errNilTaskFunc))
	}
	cfg := newTaskConfig(opts)
	return Task{branch: b, src: &singleSource{sourceState: sourceState{w: cfg.weight}, fn: fn}}
}

func (b *branch) NewTasks(count int, fn func(ctx context.Context, index int) error, opts ...TaskOption) Task {
	if count < 0 {
		panic(fmt.Errorf("%s.NewTasks(%d): %w: want >= 0", b, count, errInvalidValue))
	}
	if count == 0 {
		return Task{branch: b}
	}
	if fn == nil {
		panic(fmt.Errorf("%s.NewTasks: %w", b, errNilTaskFunc))
	}
	cfg := newTaskConfig(opts)
	return Task{branch: b, src: &countSource{sourceState: sourceState{w: cfg.weight}, count: count, fn: fn}}
}

// poolHandle is the Pool handed out by AddPool.
type poolHandle struct{ b *branch }

func (p *poolHandle) String() string { return p.b.String() }
func (p *poolHandle) unit() *unit    { return p.b.start }

func (p *poolHandle) SetLimit(limit int) Pool {
	p.b.start.setLimit(limit)
	return p
}

func (p *poolHandle) Limit() int { return int(p.b.start.limit.Load()) }

func (p *poolHandle) NewTask(fn TaskFunc, opts ...TaskOption) Task { return p.b.NewTask(fn, opts...) }

func (p *poolHandle) NewTasks(count int, fn func(ctx context.Context, index int) error, opts ...TaskOption) Task {
	return p.b.NewTasks(count, fn, opts...)
}

// laneHandle is the Lane handed out by AddLane.
type laneHandle struct{ b *branch }

func (l *laneHandle) String() string { return l.b.String() }
func (l *laneHandle) unit() *unit    { return l.b.start }

func (l *laneHandle) AddStage(opts ...NodeOption) Stage { return l.b.series.AddStage(opts...) }

func (l *laneHandle) AddFanOut(opts ...NodeOption) FanOut { return l.b.series.AddFanOut(opts...) }

// Retain keeps the lane's entrance slot until the returned release is called (see the Lane and RetainableStage
// interfaces).
func (l *laneHandle) Retain(ctx context.Context) func() {
	return l.b.fanout.series.conveyor.retain(ctx, l.b.start)
}

// RetainFor hands the lane's entrance slot to a background operation (see the Lane and RetainableStage interfaces).
func (l *laneHandle) RetainFor(ctx context.Context, fn TaskFunc) TaskGroup {
	return l.b.fanout.series.conveyor.retainFor(ctx, l.b.start, fn)
}

func (l *laneHandle) NewTask(fn TaskFunc, opts ...TaskOption) Task { return l.b.NewTask(fn, opts...) }

func (l *laneHandle) NewTasks(count int, fn func(ctx context.Context, index int) error, opts ...TaskOption) Task {
	return l.b.NewTasks(count, fn, opts...)
}
