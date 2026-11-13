package conveyor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// testTimeout bounds every test run so a deadlock fails loudly instead of hanging the suite. It is generous on
// purpose: no test asserts timing, and under -race with GOMAXPROCS=1 the race detector's per-synchronization cost
// dominates a child-heavy scenario by more than an order of magnitude.
const testTimeout = 60 * time.Second

// runUntil runs c until `want` items have been created, then cancels the run context and returns Run's error.
// proc receives the item's number, so a test can vary behavior per item.
//
// Items beyond want take no part: they park on the start stage until the cancellation instead of returning at once.
// Returning would free the start stage for the next such item, and a worker churning items in a tight loop starves the
// items under test of CPU — badly enough under the race detector with GOMAXPROCS=1 to turn sub-second tests into
// minutes.
func runUntil(t *testing.T, c Conveyor, want int64, proc func(ctx context.Context, no int64) error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	stopped := make(chan struct{})

	return c.Run(ctx, func(ic context.Context) error {
		no, ok := ItemNoFromContext(ic)
		if !ok {
			return errors.New("item context carries no item number")
		}
		if no > want {
			<-stopped
			return nil
		}
		err := proc(ic, no)
		if no == want {
			// Stop creating items only after the last interesting one has done its work. Items still in flight
			// are left to finish (no drain timeout option, so nothing bounds them), so their assertions still hold.
			if err == nil {
				cancel() // a failure stops the run by itself; canceling first would make ctx the first trigger
			}
			close(stopped)
		}
		return err
	})
}

// runN runs c for exactly `want` items and fails the test unless Run ended with the expected shutdown cause
// (context.Canceled), i.e. no item failed.
func runNOK(t *testing.T, c Conveyor, want int64, proc func(ctx context.Context, no int64) error) {
	t.Helper()
	err := runUntil(t, c, want, proc)
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// runFailedWith reports whether a Run result shows the failure target: as the trigger, or, when the Run context was
// canceled first, as the first failure that followed it (RunError.DrainError).
func runFailedWith(err, target error) bool {
	if errors.Is(err, target) {
		return true
	}
	var re RunError
	return errors.As(err, &re) && errors.Is(re.DrainError(), target)
}

// runOnce runs a single item through c and returns Run's error. Used for the many tests that only need one
// journey. Later items take no part; they park until the first one is done, for the reason given at runUntil.
func runOnce(t *testing.T, c Conveyor, proc func(ctx context.Context) error) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	var once sync.Once
	stopped := make(chan struct{})
	return c.Run(ctx, func(ic context.Context) error {
		var err error
		ran := false
		once.Do(func() {
			ran = true
			err = proc(ic)
			if err == nil {
				cancel() // a failure stops the run by itself; canceling first would make ctx the first trigger
			}
			close(stopped)
		})
		if !ran {
			<-stopped
		}
		return err
	})
}

// gauge tracks concurrent occupancy: peak concurrency and total entries.
type gauge struct {
	mu      sync.Mutex
	cur     int
	peak    int
	entries int
}

func (g *gauge) enter() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.cur++
	g.entries++
	if g.cur > g.peak {
		g.peak = g.cur
	}
}

func (g *gauge) leave() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.cur--
}

func (g *gauge) snapshot() (peak, entries int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peak, g.entries
}

// current reports how many are inside right now. Use it to synchronize on the body of a stage having been reached: a
// node's occupancy is taken inside MoveTo, before the item's code runs, so it answers a different question.
func (g *gauge) current() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cur
}

// hold runs body while counted by the gauge.
func (g *gauge) hold(body func() error) error {
	g.enter()
	defer g.leave()
	return body()
}

// workGauge tracks how many items have fan-out work outstanding — scheduled on the branches and not yet finished — and
// the peak that number reached. It is the instrument for the fan-out's capacity bound: what the node's limit must
// cap is exactly this number, whatever the item does after scheduling.
type workGauge struct {
	mu   sync.Mutex
	cur  int
	peak int
}

// item returns a handle for one item's work of `tasks` tasks.
func (g *workGauge) item(tasks int) *itemWork {
	return &itemWork{g: g, remaining: tasks}
}

func (g *workGauge) peakValue() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peak
}

// itemWork counts one item's outstanding tasks. The window opens at scheduled() — called once MoveTo has returned,
// so the tasks really are on the branches — and closes when the last task reports taskDone(). Work that finished
// before scheduled() is never counted, which can only understate the peak, never inflate it.
type itemWork struct {
	g         *workGauge
	remaining int
	counted   bool
	done      bool
}

func (w *itemWork) scheduled() {
	w.g.mu.Lock()
	defer w.g.mu.Unlock()
	if w.done {
		return
	}
	w.counted = true
	w.g.cur++
	if w.g.cur > w.g.peak {
		w.g.peak = w.g.cur
	}
}

func (w *itemWork) taskDone() {
	w.g.mu.Lock()
	defer w.g.mu.Unlock()
	if w.remaining--; w.remaining > 0 {
		return
	}
	w.done = true
	if w.counted {
		w.counted = false
		w.g.cur--
	}
}

// recorder collects an ordered log of events under a lock.
type recorder struct {
	mu     sync.Mutex
	events []string
}

func (r *recorder) add(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf(format, args...))
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// numbers collects an ordered log of int64s (item numbers, indexes).
type numbers struct {
	mu   sync.Mutex
	vals []int64
}

func (n *numbers) add(v int64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.vals = append(n.vals, v)
}

func (n *numbers) all() []int64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]int64(nil), n.vals...)
}

// assertStrictlyIncreasing fails unless vals is 1,2,3,... — the fingerprint of an order-preserving stage.
func assertStrictlyIncreasing(t *testing.T, vals []int64, msg string) {
	t.Helper()
	for i, v := range vals {
		if v != int64(i+1) {
			t.Fatalf("%s: expected 1..n in order, got %v", msg, vals)
		}
	}
}

// assertNonDecreasing fails unless vals never goes backwards.
func assertNonDecreasing(t *testing.T, vals []int64, msg string) {
	t.Helper()
	for i := 1; i < len(vals); i++ {
		if vals[i] < vals[i-1] {
			t.Fatalf("%s: order went backwards at %d: %v", msg, i, vals)
		}
	}
}

// assertPanics runs fn and fails unless it panics with an error matching want.
func assertPanics(t *testing.T, want error, fn func()) {
	t.Helper()
	defer func() {
		rec := recover()
		if rec == nil {
			t.Fatalf("expected a panic with %v, got none", want)
		}
		err, ok := rec.(error)
		if !ok || !errors.Is(err, want) {
			t.Fatalf("expected a panic matching %v, got %v", want, rec)
		}
	}()
	fn()
}

// recoveredErr runs fn and returns the error it panicked with, or nil if it did not panic. Unlike assertPanics it
// asserts nothing, which is what makes it safe on a worker goroutine: assertPanics reports a mismatch with Fatalf,
// and Fatalf off the test goroutine calls runtime.Goexit — so the task would never return, its task group would never
// settle, and the run would hang instead of failing. Capture the panic here and assert on the test goroutine.
func recoveredErr(fn func()) (err error) {
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}
		if e, ok := rec.(error); ok {
			err = e
			return
		}
		err = fmt.Errorf("%v", rec)
	}()
	fn()
	return nil
}

// waitFor blocks until cond returns true and reports whether it did, failing the test on timeout. Used to
// synchronize on runtime state (occupancy, counters) without sleeping.
//
// It reports the timeout with Errorf rather than Fatalf: most call sites run on a helper goroutine, where Fatalf is
// not allowed (it would end that goroutine instead of the test, leaving the failure half-reported). Callers that must
// stop early can check the result; the rest simply proceed, and their own assertions fail.
func waitFor(t *testing.T, msg string, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(200 * time.Microsecond)
	}
	t.Errorf("timed out waiting for %s", msg)
	return false
}

// implOf reaches the Conveyor implementation. Conveyor is an interface, so the white-box assertions below go
// through here — which only an in-package test can do, and which is the point: the topology bookkeeping and the
// live run they inspect are internals, not API.
func implOf(c Conveyor) *conveyor { return c.(*conveyor) }

// itemOf reaches the item behind an ItemProcessor's context, for the few tests that must drive the item's own context
// directly (cancel it with no other wake-up) to pin how the runtime reacts to it. Everything else goes through the
// public API.
func itemOf(ctx context.Context) *item { return ctx.Value(itemCtxKey).(*item) }

// bodyStateOf reports the body state of ctx's item at fan-out f, for the one transition the public API reflects only
// indirectly: completion sealing an open body after the processor returned.
func bodyStateOf(ctx context.Context, f FanOut) bodyState {
	it := itemOf(ctx)
	it.run.mu.Lock()
	defer it.run.mu.Unlock()
	return it.body[f.unit().index]
}

// occupancyOf reports the live occupancy of a unit, for tests that assert on runtime state.
func occupancyOf(c Conveyor, u Unit) int {
	r := implOf(c).currentRun.Load()
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.occupancy[u.unit().index]
}

// parkedOf reports how many callers are blocked in waitUntil, for tests that must cancel or fail only once a wait has
// really started (a check on occupancy alone cannot tell "inside the node" from "inside the node and waiting").
func parkedOf(c Conveyor) int {
	r := implOf(c).currentRun.Load()
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.parked
}

// inFlightOf reports how many root items are in flight now.
func inFlightOf(c Conveyor) int {
	r := implOf(c).currentRun.Load()
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inFlight
}

// liveWorkers reports the current size of the worker pool.
func liveWorkers(c Conveyor) int {
	r := implOf(c).currentRun.Load()
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.liveWorkers
}

// obsGauge is what an Observer consumer can keep of one counter in any delivery order: the sum of the changes and
// the largest level.
type obsGauge struct {
	cur, peak int
}

func (g *obsGauge) add(delta, level int) {
	g.cur += delta
	g.peak = max(g.peak, level)
}

// obsRec is a test Observer that keeps an obsGauge per counter, counts the events and notes ReleasedEvents with
// impossible durations.
type obsRec struct {
	mu       sync.Mutex
	inFlight obsGauge
	workers  obsGauge
	occupied map[Unit]*obsGauge
	queued   map[Unit]*obsGauge
	events   int
	badSpans []string
}

// newObserved is New with an obsRec attached.
func newObserved(opts ...Option) (Conveyor, *obsRec) {
	rec := &obsRec{occupied: map[Unit]*obsGauge{}, queued: map[Unit]*obsGauge{}}
	return New(append(opts, WithObserver(rec.observer()))...), rec
}

func (o *obsRec) observer() Observer {
	unitGauge := func(m map[Unit]*obsGauge, u Unit) *obsGauge {
		g := m[u]
		if g == nil {
			g = &obsGauge{}
			m[u] = g
		}
		return g
	}
	locked := func(fn func()) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.events++
		fn()
	}
	return Observer{
		ItemStarted: func(e ItemStartedEvent) { locked(func() { o.inFlight.add(1, e.InFlight) }) },
		ItemDone:    func(e ItemDoneEvent) { locked(func() { o.inFlight.add(-1, e.InFlight) }) },
		Queued:      func(e QueueEvent) { locked(func() { unitGauge(o.queued, e.Unit).add(1, e.Queued) }) },
		Dequeued:    func(e QueueEvent) { locked(func() { unitGauge(o.queued, e.Unit).add(-1, e.Queued) }) },
		Occupied: func(e OccupiedEvent) {
			locked(func() { unitGauge(o.occupied, e.Unit).add(e.Weight, e.Occupied) })
		},
		Released: func(e ReleasedEvent) {
			locked(func() {
				unitGauge(o.occupied, e.Unit).add(-e.Weight, e.Occupied)
				// An error is reported only where the item did not move on, and there Worked is all of Held.
				if e.Worked < 0 || e.Worked > e.Held || (e.Err != nil && e.Worked != e.Held) {
					o.badSpans = append(o.badSpans, sprintf("%s: Held %v, Worked %v, Err %v", e.Unit, e.Held, e.Worked, e.Err))
				}
			})
		},
		WorkersChanged: func(e WorkersEvent) { locked(func() { o.workers.add(e.Delta, e.Live) }) },
	}
}

// occ / queue / flight / live read one gauge (the zero gauge for a unit with no events).
func (o *obsRec) occ(u Unit) obsGauge {
	o.mu.Lock()
	defer o.mu.Unlock()
	if g := o.occupied[u]; g != nil {
		return *g
	}
	return obsGauge{}
}

func (o *obsRec) queue(u Unit) obsGauge {
	o.mu.Lock()
	defer o.mu.Unlock()
	if g := o.queued[u]; g != nil {
		return *g
	}
	return obsGauge{}
}

func (o *obsRec) flight() obsGauge {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.inFlight
}

func (o *obsRec) live() obsGauge {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.workers
}

// occupiedUnits lists the names of the units that reported occupancy, sorted.
func (o *obsRec) occupiedUnits() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	names := make([]string, 0, len(o.occupied))
	for u := range o.occupied {
		names = append(names, u.String())
	}
	slices.Sort(names)
	return names
}

// assertBalanced checks what Run promises an Observer once it has returned: events came, every sum is back at 0, and
// every release had possible durations.
func (o *obsRec) assertBalanced(t *testing.T) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.events == 0 {
		t.Errorf("the observer got no events")
	}
	if o.inFlight.cur != 0 || o.workers.cur != 0 {
		t.Errorf("after the run: in flight %d, workers %d, want 0 and 0", o.inFlight.cur, o.workers.cur)
	}
	for u, g := range o.occupied {
		if g.cur != 0 {
			t.Errorf("after the run: %s still has %d occupied", u, g.cur)
		}
	}
	for u, g := range o.queued {
		if g.cur != 0 {
			t.Errorf("after the run: %s still has %d queued", u, g.cur)
		}
	}
	for _, s := range o.badSpans {
		t.Errorf("released with wrong durations: %s", s)
	}
}

// sprintf is a tiny alias so tests can build expected event strings inline.
func sprintf(format string, args ...any) string { return fmt.Sprintf(format, args...) }

// queueOccupancy reports how many items are waiting in front of a node right now — the waiting room's own counter,
// which is capacity on the node rather than a unit of its own.
func queueOccupancy(c Conveyor, u Unit) int {
	r := implOf(c).currentRun.Load()
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.queued[u.unit().index]
}

// branchScope reports a branch's own scope id. Branch is an interface, so this reaches through to the implementation — which
// only an in-package test can do, and which is the point: the scope is internal bookkeeping, not API.
func branchScope(b Branch) int { return branchOf(b).series.id }

// runAsync runs c on its own goroutine and returns the cancel of its Run context and a channel with Run's result.
func runAsync(c Conveyor, proc ItemProcessor) (context.CancelCauseFunc, <-chan error) {
	ctx, cancel := context.WithCancelCause(context.Background())
	done := make(chan error, 1)
	go func() {
		tctx, tcancel := context.WithTimeout(ctx, testTimeout)
		defer tcancel()
		done <- c.Run(tctx, proc)
	}()
	return cancel, done
}

// recvErr receives one error from ch, failing the test on timeout.
func recvErr(t *testing.T, what string, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(testTimeout):
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

// recvErrWithin receives one error from ch and reports whether it came within d. Use it where a broken property
// leaves the sender blocked, so the test fails fast instead of at testTimeout.
func recvErrWithin(ch <-chan error, d time.Duration) (error, bool) {
	select {
	case err := <-ch:
		return err, true
	case <-time.After(d):
		return nil, false
	}
}

// shutdownBegun reports whether the live run has begun its shutdown.
func shutdownBegun(c Conveyor) bool {
	r := implOf(c).currentRun.Load()
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stopCreating
}

// signal closes ch; used by items to report that they reached a place.
func signal(ch chan struct{}) { close(ch) }

func itemNo(ctx context.Context) int64 {
	no, _ := ItemNoFromContext(ctx)
	return no
}

// branchOf returns the implementation behind a Pool or Lane handle.
func branchOf(b Branch) *branch {
	switch h := b.(type) {
	case *poolHandle:
		return h.b
	case *laneHandle:
		return h.b
	}
	panic(fmt.Sprintf("unknown branch handle %T", b))
}

// groupErr reads w's recorded outcome without joining it (white-box; the API has no getter).
func groupErr(w TaskGroup) error {
	g := w.(*taskGroup)
	if g.run == nil {
		return g.err
	}
	g.run.mu.Lock()
	defer g.run.mu.Unlock()
	return g.err
}
