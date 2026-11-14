package conveyor

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// within runs fn on its own goroutine and fails the test if it does not return in time: a call that needs run.mu
// would otherwise hang the whole test binary when the lock is held.
func within(t *testing.T, what string, fn func()) bool {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
		return true
	case <-time.After(10 * time.Second):
		t.Errorf("%s did not return in time", what)
		return false
	}
}

// TestObserverBalancedWhenRunReturns: every event of a run is delivered before Run returns, and by then every taken
// weight is given back, every queued entry is dequeued and every item is done — over stages, a waiting room, a pool,
// a lane with an interior stage, and retained work.
func TestObserverBalancedWhenRunReturns(t *testing.T) {
	c, rec := newObserved()
	a := c.AddStage(WithName("a")).SetLimit(2).SetQueueSize(2)
	fo := c.AddFanOut(WithName("fo")).SetLimit(2)
	pool := fo.AddPool(WithName("pool")).SetLimit(2)
	lane := fo.AddLane(WithName("lane"))
	in := lane.AddStage(WithName("in")).SetLimit(2)
	commit := c.AddStage(WithName("commit"))

	const items = 40
	runNOK(t, c, items, func(ctx context.Context, no int64) error {
		if err := a.MoveTo(ctx); err != nil {
			return err
		}
		bg := a.RetainFor(ctx, func(context.Context) error { return nil })
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx,
				pool.NewTasks(3, func(context.Context, int) error { return nil }, WithWeight(2)),
				lane.NewTasks(2, func(cctx context.Context, _ int) error { return in.MoveTo(cctx) }),
			)
		}
		if err != nil {
			return err
		}
		if err := commit.MoveTo(ctx); err != nil {
			return err
		}
		return bg.Wait(ctx)
	})

	// No waiting here: Run has returned, so the observer has everything.
	rec.assertBalanced(t)
	want := []string{"a", "commit", "fo", "in", "lane", "pool", "start"}
	if got := rec.occupiedUnits(); !slices.Equal(got, want) {
		t.Errorf("units with occupancy events = %v, want %v", got, want)
	}
	if peak := rec.occ(pool).peak; peak != 2 {
		t.Errorf("pool peak = %d, want 2: a task of weight 2 fills the limit", peak)
	}
	if peak := rec.flight().peak; peak < 1 {
		t.Errorf("in-flight peak = %d, want >= 1", peak)
	}
	if peak := rec.live().peak; peak < 1 {
		t.Errorf("worker peak = %d, want >= 1", peak)
	}
}

// TestObserverSeparatesNodeAndQueue: occupancy events describe the node itself and queue events its waiting room, so
// a jammed stage shows as one item working with the queue full behind it.
func TestObserverSeparatesNodeAndQueue(t *testing.T) {
	c, rec := newObserved()
	s1 := c.AddStage(WithName("s1"))
	s2 := c.AddStage(WithName("s2")).SetQueueSize(2)

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	release := make(chan struct{})
	sampled := make(chan struct{})
	var blocked atomic.Bool

	go func() {
		defer close(sampled)
		waitFor(t, "the observer to see s2 busy with a full queue behind it", func() bool {
			return rec.occ(s2).cur == 1 && rec.queue(s2).cur == 2
		})
		close(release)
		cancel()
	}()

	_ = c.Run(ctx, func(ic context.Context) error {
		if err := s1.MoveTo(ic); err != nil {
			return err
		}
		if err := s2.MoveTo(ic); err != nil {
			return err
		}
		if blocked.CompareAndSwap(false, true) {
			select { // the first item jams s2 while the sample is taken
			case <-release:
			case <-ic.Done():
			}
		}
		return nil
	})
	<-sampled

	if peak := rec.occ(s2).peak; peak != 1 {
		t.Errorf("s2 occupancy peak = %d, want 1 — its own limit bounds the work", peak)
	}
	if peak := rec.queue(s2).peak; peak != 2 {
		t.Errorf("s2 queue peak = %d, want 2 (its waiting room was full)", peak)
	}
	if g := rec.queue(s1); g != (obsGauge{}) {
		t.Errorf("s1 has no queue, yet the observer saw %+v", g)
	}
	rec.assertBalanced(t)
}

// TestObserverCatchesTransients: an occupancy that came and went is still seen — the point of pushed events over a
// sampled value.
func TestObserverCatchesTransients(t *testing.T) {
	c, rec := newObserved()
	s := c.AddStage(WithName("s"))
	after := c.AddStage(WithName("after"))

	var during obsGauge
	err := runOnce(t, c, func(ctx context.Context) error {
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		if err := after.MoveTo(ctx); err != nil { // entering the next stage releases s
			return err
		}
		during = rec.occ(s) // this goroutine's own events have been delivered: hooks run before MoveTo returns
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	if during.cur != 0 || during.peak != 1 {
		t.Fatalf("s after the item moved on: %+v, want cur 0 and peak 1", during)
	}
}

// TestObserverInFlightCountsOwnItemsOnly: item events count the conveyor's own items, so a lane turning each item
// into many child journeys must not inflate them; worker events report the pool that runs those items.
func TestObserverInFlightCountsOwnItemsOnly(t *testing.T) {
	c, rec := newObserved()
	fo := c.AddFanOut(WithName("fo")) // limit 1
	lane := fo.AddLane(WithName("lane"))
	mid := lane.AddStage(WithName("mid")).SetLimit(4)
	tail := lane.AddStage(WithName("tail")).SetLimit(4)
	commit := c.AddStage(WithName("commit"))

	runNOK(t, c, 5, func(ctx context.Context, no int64) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx, lane.NewTasks(8, func(cctx context.Context, i int) error {
				if err := mid.MoveTo(cctx); err != nil {
					return err
				}
				return tail.MoveTo(cctx)
			}))
		}
		if err != nil {
			return err
		}
		return commit.MoveTo(ctx)
	})

	// start(1) + fan-out(1) + commit(1) = 3 items of the conveyor itself; the 8 children per item are not counted.
	if got := rec.flight().peak; got < 1 || got > 3 {
		t.Fatalf("in-flight peak = %d, want 1..3 (children must not be counted)", got)
	}
	if got := rec.live().peak; got < 1 {
		t.Fatalf("worker peak = %d, want > 0", got)
	}
	if got := rec.occ(mid).peak; got < 1 || got > 4 {
		t.Fatalf("mid peak = %d, want 1..4: the children's own moves are reported", got)
	}
	rec.assertBalanced(t)
}

// TestObserverReportsPoolBacklog: a branch's queue is its waiting room, so items whose work it has accepted but not
// yet started show up as queue events of the branch. That is the only thing separating a saturated branch from a
// merely busy one, and because a collection leaves the queue as soon as its work is handed out, the backlog counts
// unstarted work rather than work still running.
func TestObserverReportsPoolBacklog(t *testing.T) {
	c, rec := newObserved()
	// Three items may be inside, so three may enqueue. Buffered: under the default, an item whose batch waits for the
	// pool would keep its start slot, and no third item would be created.
	fo := c.AddFanOut(WithName("fo")).SetLimit(3).SetBackpressure(BackpressureBuffered)
	pool := fo.AddPool(WithName("pool")) // limit 1: one piece of work at a time

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	release := make(chan struct{})
	sampled := make(chan struct{})

	go func() {
		defer close(sampled)
		// Item 1's work is running, and left the queue when it was handed out; items 2 and 3 are the backlog.
		waitFor(t, "the observer to see two items' work queued behind the running one", func() bool {
			return rec.occ(pool).cur == 1 && rec.queue(pool).cur == 2
		})
		close(release)
		waitFor(t, "the observed backlog to drain", func() bool { return rec.queue(pool).cur == 0 })
		cancel()
	}()

	_ = c.Run(ctx, func(ic context.Context) error {
		err := fo.MoveTo(ic)
		if err == nil {
			err = fo.Schedule(ic, pool.NewTask(func(tctx context.Context) error {
				select {
				case <-release:
				case <-tctx.Done():
				}
				return nil
			}))
		}
		return err
	})
	<-sampled

	if peak := rec.occ(pool).peak; peak != 1 {
		t.Errorf("pool occupancy peak = %d, want 1 — a backlog is not occupancy", peak)
	}
	rec.assertBalanced(t)
}

// TestObserverQueuedCountsSpawnedCollections: work a running task schedules for its own item counts as the branch's
// backlog like any other queued collection — one entry per Schedule call.
func TestObserverQueuedCountsSpawnedCollections(t *testing.T) {
	c, rec := newObserved()
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool")) // limit 1: the spawns queue behind the spawner
	commit := c.AddStage(WithName("commit"))

	release := make(chan struct{})
	noop := func(context.Context) error { return nil }
	var busy obsGauge
	err := runOnce(t, c, func(ctx context.Context) error {
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		err := fo.Schedule(ctx, pool.NewTask(func(tctx context.Context) error {
			for i := 0; i < 2; i++ {
				if err := fo.Schedule(tctx, pool.NewTask(noop)); err != nil {
					return err
				}
			}
			busy = rec.queue(pool) // the task's own Schedule calls have reported
			close(release)
			return nil
		}))
		if err != nil {
			return err
		}
		<-release
		return commit.MoveTo(ctx)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	// The root submission was handed out at once (queued and dequeued), then the two spawns queued behind the spawner.
	if busy.cur != 2 || busy.peak != 2 {
		t.Errorf("pool queue while the spawner runs: %+v, want cur 2 and peak 2", busy)
	}
	rec.assertBalanced(t)
}

// TestObserverFanOutCountsAnEmptyVisit: an item inside a fan-out that has scheduled nothing still holds a slot, and
// the events say so.
func TestObserverFanOutCountsAnEmptyVisit(t *testing.T) {
	c, rec := newObserved()
	fo := c.AddFanOut(WithName("fo")).SetLimit(2)
	fo.AddPool(WithName("pool"))
	commit := c.AddStage(WithName("commit"))

	var inside obsGauge
	err := runOnce(t, c, func(ctx context.Context) error {
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		inside = rec.occ(fo)
		return commit.MoveTo(ctx)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	if inside.cur != 1 {
		t.Errorf("fo during an empty visit: %+v, want cur 1", inside)
	}
}

// TestObserverDurations: Waited covers the time an item was blocked in MoveTo, Held the time its weight was kept, and
// an item's Duration its whole life.
func TestObserverDurations(t *testing.T) {
	const hold = 30 * time.Millisecond
	var mu sync.Mutex
	var waited, held, lived []time.Duration
	var s Stage
	c := New(WithObserver(Observer{
		Occupied: func(e OccupiedEvent) {
			if e.Unit == s {
				mu.Lock()
				waited = append(waited, e.Waited)
				mu.Unlock()
			}
		},
		Released: func(e ReleasedEvent) {
			if e.Unit == s {
				mu.Lock()
				held = append(held, e.Held)
				mu.Unlock()
			}
		},
		ItemDone: func(e ItemDoneEvent) {
			mu.Lock()
			lived = append(lived, e.Duration)
			mu.Unlock()
		},
	}))
	s = c.AddStage(WithName("s"))

	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		if no == 1 {
			waitFor(t, "item 2 to wait at the door of s", func() bool { return parkedOf(c) == 1 })
			time.Sleep(hold)
		}
		return nil
	})

	mu.Lock()
	defer mu.Unlock()
	if len(waited) < 2 || len(held) < 2 || len(lived) < 2 {
		t.Fatalf("events for s: %d occupied, %d released, %d items done, want at least 2 each",
			len(waited), len(held), len(lived))
	}
	// Entry to s is in item order, and item 1 leaves it (on completion) before item 2 does.
	if waited[0] >= waited[1] {
		t.Errorf("item 1 Waited = %v, want less than item 2's %v: s was free for item 1", waited[0], waited[1])
	}
	if waited[1] < hold {
		t.Errorf("item 2 Waited = %v, want at least %v: it was blocked while item 1 slept", waited[1], hold)
	}
	if held[0] < hold {
		t.Errorf("item 1 Held = %v, want at least %v", held[0], hold)
	}
	if slices.Max(lived) < hold {
		t.Errorf("longest item Duration = %v, want at least %v", slices.Max(lived), hold)
	}
}

// TestObserverTaskWaited: a task's Waited runs from the moment its submission was queued on the branch.
func TestObserverTaskWaited(t *testing.T) {
	const hold = 30 * time.Millisecond
	var mu sync.Mutex
	var waited, held []time.Duration
	var pool Pool
	c := New(WithObserver(Observer{
		Occupied: func(e OccupiedEvent) {
			if e.Unit == pool {
				mu.Lock()
				waited = append(waited, e.Waited)
				mu.Unlock()
			}
		},
		Released: func(e ReleasedEvent) {
			if e.Unit == pool {
				mu.Lock()
				held = append(held, e.Held)
				mu.Unlock()
			}
		},
	}))
	fo := c.AddFanOut(WithName("fo"))
	pool = fo.AddPool(WithName("pool")) // limit 1: the second task waits for the first
	commit := c.AddStage(WithName("commit"))

	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx, pool.NewTasks(2, func(context.Context, int) error {
				time.Sleep(hold)
				return nil
			}))
		}
		if err != nil {
			return err
		}
		return commit.MoveTo(ctx)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(waited) != 2 || len(held) != 2 {
		t.Fatalf("pool events: %d occupied, %d released, want 2 and 2", len(waited), len(held))
	}
	if slices.Max(waited) < hold {
		t.Errorf("task Waited = %v, want one of at least %v: the second task waited for the first", waited, hold)
	}
	if slices.Min(held) < hold {
		t.Errorf("task Held = %v, want each at least %v", held, hold)
	}
}

// releaseLog is a test Observer that keeps the ReleasedEvents of each unit.
type releaseLog struct {
	mu  sync.Mutex
	evs map[Unit][]ReleasedEvent
}

func newReleaseLog() *releaseLog { return &releaseLog{evs: map[Unit][]ReleasedEvent{}} }

func (l *releaseLog) observer() Observer {
	return Observer{Released: func(e ReleasedEvent) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.evs[e.Unit] = append(l.evs[e.Unit], e)
	}}
}

// of returns the releases of u in delivery order.
func (l *releaseLog) of(u Unit) []ReleasedEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.evs[u])
}

// maxKept returns the longest Held - Worked of evs: the longest time a weight was kept after its item began to move
// on.
func maxKept(evs []ReleasedEvent) time.Duration {
	var kept time.Duration
	for _, e := range evs {
		kept = max(kept, e.Held-e.Worked)
	}
	return kept
}

// TestObserverWorked: a stage's Worked ends when the item begins the move out of it, so the wait for room in the next
// node is in Held only. In the node where the item ends, Worked is all of Held.
func TestObserverWorked(t *testing.T) {
	const hold = 30 * time.Millisecond
	log := newReleaseLog()
	c := New(WithObserver(log.observer()))
	a := c.AddStage(WithName("a")).SetLimit(2)
	b := c.AddStage(WithName("b")) // limit 1: item 2 waits in a while item 1 is in b

	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if err := a.MoveTo(ctx); err != nil {
			return err
		}
		if no == 2 {
			time.Sleep(hold) // its own work in a
		}
		if err := b.MoveTo(ctx); err != nil {
			return err
		}
		if no == 1 {
			waitFor(t, "item 2 to wait at the door of b", func() bool { return parkedOf(c) == 1 })
			time.Sleep(hold)
		}
		return nil
	})

	inA, inB := log.of(a), log.of(b)
	if len(inA) != 2 || len(inB) != 2 {
		t.Fatalf("releases: %d of a, %d of b, want 2 and 2", len(inA), len(inB))
	}
	second := inA[0] // item 2 holds a the longest: its own work, then the wait for b
	if inA[1].Held > second.Held {
		second = inA[1]
	}
	if second.Worked < hold {
		t.Errorf("item 2 in a: Worked = %v, want at least %v of its own work", second.Worked, hold)
	}
	if kept := second.Held - second.Worked; kept < hold {
		t.Errorf("item 2 in a: Held - Worked = %v, want at least %v of waiting for b", kept, hold)
	}
	for _, e := range inA {
		if e.Err != nil {
			t.Errorf("a, which the item moved on from: Err = %v, want nil", e.Err)
		}
	}
	for _, e := range inB {
		if e.Worked != e.Held || e.Err != nil {
			t.Errorf("b, where the item ended: Held %v, Worked %v, Err %v; want Worked == Held, no Err",
				e.Held, e.Worked, e.Err)
		}
	}
}

// TestObserverWorkedFanOut: a fan-out's Worked includes the wait for the item's tasks there, which are its work. A
// pool task's Worked is its Held.
func TestObserverWorkedFanOut(t *testing.T) {
	const hold = 30 * time.Millisecond
	log := newReleaseLog()
	c := New(WithObserver(log.observer()))
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool"))
	commit := c.AddStage(WithName("commit"))

	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx, pool.NewTasks(1, func(context.Context, int) error {
				time.Sleep(hold)
				return nil
			}))
		}
		if err != nil {
			return err
		}
		return commit.MoveTo(ctx)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}

	inFo, inPool := log.of(fo), log.of(pool)
	if len(inFo) != 1 || len(inPool) != 1 {
		t.Fatalf("releases: %d of fo, %d of pool, want 1 and 1", len(inFo), len(inPool))
	}
	if e := inFo[0]; e.Worked < hold {
		t.Errorf("fo: Worked = %v, want at least %v: the item waited there for its task", e.Worked, hold)
	}
	if e := inPool[0]; e.Worked != e.Held || e.Held < hold {
		t.Errorf("pool: Held %v, Worked %v, want equal and at least %v", e.Held, e.Worked, hold)
	}
}

// TestObserverWorkedKept: a weight kept after the item moved on, by Retain or by a Balanced fan-out until the item's
// first task starts, is in Held but not in Worked.
func TestObserverWorkedKept(t *testing.T) {
	const hold = 30 * time.Millisecond

	t.Run("Retain", func(t *testing.T) {
		log := newReleaseLog()
		c := New(WithObserver(log.observer()))
		a := c.AddStage(WithName("a"))
		b := c.AddStage(WithName("b"))

		err := runOnce(t, c, func(ctx context.Context) error {
			if err := a.MoveTo(ctx); err != nil {
				return err
			}
			release := a.Retain(ctx)
			if err := b.MoveTo(ctx); err != nil {
				return err
			}
			time.Sleep(hold)
			release()
			return nil
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run failed: %v", err)
		}

		inA := log.of(a)
		if len(inA) != 1 {
			t.Fatalf("releases of a: %d, want 1", len(inA))
		}
		if e := inA[0]; e.Held-e.Worked < hold || e.Err != nil {
			t.Errorf("a: Held %v, Worked %v, Err %v; want Held - Worked at least %v, no Err",
				e.Held, e.Worked, e.Err, hold)
		}
	})

	t.Run("Balanced", func(t *testing.T) {
		log := newReleaseLog()
		c := New(WithObserver(log.observer()))
		fo := c.AddFanOut(WithName("fo")).SetLimit(2)
		pool := fo.AddPool(WithName("pool")) // limit 1: item 2's task waits for item 1's

		runNOK(t, c, 2, func(ctx context.Context, no int64) error {
			if err := fo.MoveTo(ctx); err != nil {
				return err
			}
			return fo.Schedule(ctx, pool.NewTasks(1, func(context.Context, int) error {
				if no == 1 {
					waitFor(t, "item 2 to enter fo", func() bool { return occupancyOf(c, fo) == 2 })
					time.Sleep(hold)
				}
				return nil
			}))
		})

		// Item 2 keeps the starting stage from its move to fo until its task starts, after item 1's.
		if kept := maxKept(log.of(c.StartingStage())); kept < hold {
			t.Errorf("start: longest Held - Worked = %v, want at least %v", kept, hold)
		}
	})
}

// TestObserverReleasedErr: Err is reported where the work ended. The node the item ended in gets the item's outcome,
// a task its own error, and a node the item moved on from gets nil, also when it is released only as the item ends.
// Nothing was canceled, so no Cause.
func TestObserverReleasedErr(t *testing.T) {
	for _, tc := range []struct {
		name   string
		branch func(FanOut) Branch
	}{
		{"pool", func(fo FanOut) Branch { return fo.AddPool(WithName("br")) }},
		{"lane", func(fo FanOut) Branch { return fo.AddLane(WithName("br")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			boom := errors.New("boom")
			log := newReleaseLog()
			c := New(WithObserver(log.observer()))
			a := c.AddStage(WithName("a"))
			fo := c.AddFanOut(WithName("fo"))
			br := tc.branch(fo)
			b := c.AddStage(WithName("b"))

			err := runOnce(t, c, func(ctx context.Context) error {
				if err := a.MoveTo(ctx); err != nil {
					return err
				}
				_ = a.Retain(ctx) // never released: freed when the item ends
				err := fo.MoveTo(ctx)
				if err == nil {
					err = fo.Schedule(ctx, br.NewTasks(1, func(context.Context, int) error { return boom }))
				}
				if err == nil {
					err = b.MoveTo(ctx) // the task failed, so the item cannot leave fo
				}
				return err
			})
			if !runFailedWith(err, boom) {
				t.Fatalf("Run = %v, want boom", err)
			}

			inA, inFo, inBr, inB := log.of(a), log.of(fo), log.of(br), log.of(b)
			if len(inA) != 1 || len(inFo) != 1 || len(inBr) != 1 || len(inB) != 0 {
				t.Fatalf("releases: %d of a, %d of fo, %d of %s, %d of b; want 1, 1, 1, 0",
					len(inA), len(inFo), len(inBr), tc.name, len(inB))
			}
			if e := inA[0]; e.Err != nil {
				t.Errorf("a, which the item moved on from: Err = %v, want nil", e.Err)
			}
			if e := inFo[0]; !errors.Is(e.Err, boom) || e.Worked != e.Held {
				t.Errorf("fo, where the item ended: Held %v, Worked %v, Err %v; want Worked == Held, Err boom",
					e.Held, e.Worked, e.Err)
			}
			if e := inBr[0]; !errors.Is(e.Err, boom) || e.Worked != e.Held {
				t.Errorf("%s: Held %v, Worked %v, Err %v; want Worked == Held, Err boom",
					tc.name, e.Held, e.Worked, e.Err)
			}
			for _, e := range [][]ReleasedEvent{inA, inFo, inBr} {
				if e[0].Cause != nil {
					t.Errorf("%s: Cause = %v, want nil", e[0].Unit, e[0].Cause)
				}
			}
		})
	}
}

// causeBranches are the branch kinds the Cause tests run over: pool work reports the error its task returned, lane
// work the outcome of its child item.
var causeBranches = []struct {
	name   string
	branch func(fo FanOut, name string) Branch
}{
	{"pool", func(fo FanOut, name string) Branch { return fo.AddPool(WithName(name)) }},
	{"lane", func(fo FanOut, name string) Branch { return fo.AddLane(WithName(name)) }},
}

// waitCanceled returns a task that reports its start on started, waits for its context to be canceled and returns
// err: a call cut mid-way, which returns its own error with no context error in it.
func waitCanceled(started chan<- struct{}, err error) func(context.Context, int) error {
	return func(ctx context.Context, _ int) error {
		started <- struct{}{}
		<-ctx.Done()
		return err
	}
}

// TestObserverReleasedCauseSibling: the first failed task of a fan-out has no Cause. A sibling it canceled has its
// TaskError as Cause, whatever it returned; a sibling that returns nil after the cancel has neither. The item ends in
// the fan-out with its own error, so no Cause there.
func TestObserverReleasedCauseSibling(t *testing.T) {
	for _, tc := range causeBranches {
		t.Run(tc.name, func(t *testing.T) {
			boom, cut := errors.New("boom"), errors.New("cut")
			log := newReleaseLog()
			c := New(WithObserver(log.observer()))
			fo := c.AddFanOut(WithName("fo"))
			a, b, ok := tc.branch(fo, "a"), tc.branch(fo, "b"), tc.branch(fo, "ok")

			started := make(chan struct{}, 2)
			err := runOnce(t, c, func(ctx context.Context) error {
				if err := fo.MoveTo(ctx); err != nil {
					return err
				}
				err := fo.Schedule(ctx,
					a.NewTasks(1, func(context.Context, int) error {
						<-started // b and ok run, or the cancel would drop them before they start
						<-started
						return boom
					}),
					b.NewTasks(1, waitCanceled(started, cut)),
					ok.NewTasks(1, waitCanceled(started, nil)),
				)
				if err != nil {
					return err
				}
				return fo.Wait(ctx)
			})
			if !runFailedWith(err, boom) {
				t.Fatalf("Run = %v, want boom", err)
			}

			inA, inB, inOK, inFo := log.of(a), log.of(b), log.of(ok), log.of(fo)
			if len(inA) != 1 || len(inB) != 1 || len(inOK) != 1 || len(inFo) != 1 {
				t.Fatalf("releases: %d of a, %d of b, %d of ok, %d of fo; want 1 each",
					len(inA), len(inB), len(inOK), len(inFo))
			}
			if e := inA[0]; !errors.Is(e.Err, boom) || e.Cause != nil {
				t.Errorf("a: Err %v, Cause %v; want boom, nil", e.Err, e.Cause)
			}
			var te TaskError
			if e := inB[0]; !errors.Is(e.Err, cut) || !errors.As(e.Cause, &te) || te.Unit() != a ||
				!errors.Is(e.Cause, boom) {
				t.Errorf("b: Err %v, Cause %v; want cut, the TaskError of a", e.Err, e.Cause)
			}
			if e := inOK[0]; e.Err != nil || e.Cause != nil {
				t.Errorf("ok: Err %v, Cause %v; want nil, nil", e.Err, e.Cause)
			}
			if e := inFo[0]; !errors.Is(e.Err, boom) || e.Cause != nil {
				t.Errorf("fo, where the item ended: Err %v, Cause %v; want boom, nil", e.Err, e.Cause)
			}
		})
	}
}

// TestObserverReleasedCauseItemFailed: work still running when its item fails has the item's error as Cause.
func TestObserverReleasedCauseItemFailed(t *testing.T) {
	for _, tc := range causeBranches {
		t.Run(tc.name, func(t *testing.T) {
			boom, cut := errors.New("boom"), errors.New("cut")
			log := newReleaseLog()
			c := New(WithObserver(log.observer()))
			fo := c.AddFanOut(WithName("fo"))
			br := tc.branch(fo, "br")

			started := make(chan struct{}, 1)
			err := runOnce(t, c, func(ctx context.Context) error {
				if err := fo.MoveTo(ctx); err != nil {
					return err
				}
				if err := fo.Schedule(ctx, br.NewTasks(1, waitCanceled(started, cut))); err != nil {
					return err
				}
				<-started
				return boom // without joining
			})
			if !runFailedWith(err, boom) {
				t.Fatalf("Run = %v, want boom", err)
			}

			inBr, inFo := log.of(br), log.of(fo)
			if len(inBr) != 1 || len(inFo) != 1 {
				t.Fatalf("releases: %d of br, %d of fo; want 1 and 1", len(inBr), len(inFo))
			}
			if e := inBr[0]; !errors.Is(e.Err, cut) || !errors.Is(e.Cause, boom) {
				t.Errorf("br: Err %v, Cause %v; want cut, boom", e.Err, e.Cause)
			}
			if e := inFo[0]; !errors.Is(e.Err, boom) || e.Cause != nil {
				t.Errorf("fo, where the item ended: Err %v, Cause %v; want boom, nil", e.Err, e.Cause)
			}
		})
	}
}

// TestObserverReleasedCauseShutdown: work the conveyor aborted has the ShutdownError as Cause. A pool task's Err stays
// what it returned; lane work and the node the item ended in report the abort as Err too, and Cause equals it.
func TestObserverReleasedCauseShutdown(t *testing.T) {
	for _, tc := range causeBranches {
		t.Run(tc.name, func(t *testing.T) {
			cut := errors.New("cut")
			log := newReleaseLog()
			c := New(WithDrainTimeout(0), WithObserver(log.observer())) // cancel in-flight items at once
			fo := c.AddFanOut(WithName("fo"))
			br := tc.branch(fo, "br")

			started := make(chan struct{}, 1)
			stop, done := runAsync(c, func(ctx context.Context) error {
				if itemNo(ctx) != 1 {
					<-ctx.Done()
					return nil
				}
				if err := fo.MoveTo(ctx); err != nil {
					return err
				}
				if err := fo.Schedule(ctx, br.NewTasks(1, waitCanceled(started, cut))); err != nil {
					return err
				}
				return fo.Wait(ctx)
			})
			<-started
			stop(errors.New("stop"))
			recvErr(t, "Run", done)

			inBr, inFo := log.of(br), log.of(fo)
			if len(inBr) != 1 || len(inFo) != 1 {
				t.Fatalf("releases: %d of br, %d of fo; want 1 and 1", len(inBr), len(inFo))
			}
			var se ShutdownError
			e := inBr[0]
			if !errors.As(e.Cause, &se) {
				t.Errorf("br: Cause = %v, want a ShutdownError", e.Cause)
			}
			if wantErr := map[string]error{"pool": cut, "lane": e.Cause}[tc.name]; e.Err != wantErr {
				t.Errorf("br: Err = %v, want %v", e.Err, wantErr)
			}
			if e := inFo[0]; !errors.As(e.Err, &se) || e.Cause != e.Err {
				t.Errorf("fo, where the item ended: Err %v, Cause %v; want the same ShutdownError", e.Err, e.Cause)
			}
		})
	}
}

// TestObserverReleasedCauseAbortedItem: an aborted item with no tasks ends with the ShutdownError, whatever it
// returned, and that is its Cause too. The node it moved on from has neither.
func TestObserverReleasedCauseAbortedItem(t *testing.T) {
	log := newReleaseLog()
	c := New(WithDrainTimeout(0), WithObserver(log.observer())) // cancel in-flight items at once
	s := c.AddStage(WithName("s"))

	stop, done := runAsync(c, func(ctx context.Context) error {
		if itemNo(ctx) != 1 {
			<-ctx.Done()
			return nil
		}
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		<-ctx.Done()
		return errors.New("cut") // a call cut mid-way
	})
	waitFor(t, "item 1 to enter s", func() bool { return occupancyOf(c, s) == 1 })
	stop(errors.New("stop"))
	recvErr(t, "Run", done)

	inS := log.of(s)
	if len(inS) != 1 {
		t.Fatalf("releases of s: %d, want 1", len(inS))
	}
	var se ShutdownError
	if e := inS[0]; !errors.As(e.Err, &se) || e.Cause != e.Err {
		t.Errorf("s, where the item ended: Err %v, Cause %v; want the same ShutdownError", e.Err, e.Cause)
	}
	for _, e := range log.of(c.StartingStage()) { // item 1 moved on; a later item returned nil
		if e.Err != nil || e.Cause != nil {
			t.Errorf("start: Err %v, Cause %v; want nil, nil", e.Err, e.Cause)
		}
	}
}

// TestObserverReleasedCauseAbortInJoin: an item that returned nil and is aborted only then, while it waits for its
// unjoined work, ends with the ShutdownError, and the node it ended in has it as Cause too.
func TestObserverReleasedCauseAbortInJoin(t *testing.T) {
	cut := errors.New("cut")
	log := newReleaseLog()
	c := New(WithDrainTimeout(0), WithObserver(log.observer())) // cancel in-flight items at once
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool"))
	s := c.AddStage(WithName("s"))

	started, returned := make(chan struct{}, 1), make(chan struct{})
	stop, done := runAsync(c, func(ctx context.Context) error {
		if itemNo(ctx) != 1 {
			<-ctx.Done()
			return nil
		}
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		if err := fo.Schedule(ctx, pool.NewTasks(1, waitCanceled(started, cut))); err != nil {
			return err
		}
		_ = fo.Retain(ctx) // never joined
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		<-started
		close(returned)
		return nil
	})
	<-returned
	stop(errors.New("stop"))
	recvErr(t, "Run", done)

	inFo, inPool, inS := log.of(fo), log.of(pool), log.of(s)
	if len(inFo) != 1 || len(inPool) != 1 || len(inS) != 1 {
		t.Fatalf("releases: %d of fo, %d of pool, %d of s; want 1 each", len(inFo), len(inPool), len(inS))
	}
	var se ShutdownError
	if e := inFo[0]; e.Err != nil || e.Cause != nil {
		t.Errorf("fo, which the item moved on from: Err %v, Cause %v; want nil, nil", e.Err, e.Cause)
	}
	if e := inPool[0]; !errors.Is(e.Err, cut) || !errors.As(e.Cause, &se) {
		t.Errorf("pool: Err %v, Cause %v; want cut, a ShutdownError", e.Err, e.Cause)
	}
	if e := inS[0]; !errors.As(e.Err, &se) || e.Cause != e.Err {
		t.Errorf("s, where the item ended: Err %v, Cause %v; want the same ShutdownError", e.Err, e.Cause)
	}
}

// TestObserverReleasedCauseLaneUnjoined: lane work that ends with an error of its own work it did not join has the
// Cause of that error. A sibling lane's failure cancels lane b's interior work: a task cut mid-way, or work dropped
// before it ran. Either way the node b's child ended in has a's TaskError as Cause, not only the cut task. The
// interior work runs on a pool, or on a lane, whose failure reaches b through its child item.
func TestObserverReleasedCauseLaneUnjoined(t *testing.T) {
	for _, br := range causeBranches {
		for _, tc := range []struct {
			name  string
			tasks int   // on b's interior branch p (one at a time): the first runs, the others can only be dropped
			cut   error // what the first one returns once canceled
		}{
			{"cut task", 1, errors.New("cut")},
			{"dropped work", 2, nil},
		} {
			t.Run(br.name+"/"+tc.name, func(t *testing.T) {
				testLaneUnjoinedCause(t, br.branch, tc.tasks, tc.cut)
			})
		}
	}
}

// testLaneUnjoinedCause runs one case of TestObserverReleasedCauseLaneUnjoined: tasks pieces of work on b's interior
// branch p, made by branch; the first returns cut once canceled.
func testLaneUnjoinedCause(t *testing.T, branch func(FanOut, string) Branch, tasks int, cut error) {
	boom := errors.New("boom")
	log := newReleaseLog()
	c := New(WithObserver(log.observer()))
	fo := c.AddFanOut(WithName("fo"))
	a, b := fo.AddLane(WithName("a")), fo.AddLane(WithName("b"))
	ifo := b.AddFanOut(WithName("ifo"))
	p := branch(ifo, "p")

	started := make(chan struct{}, 1)
	err := runOnce(t, c, func(ctx context.Context) error {
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		err := fo.Schedule(ctx,
			a.NewTasks(1, func(context.Context, int) error {
				<-started // b's first interior task runs
				return boom
			}),
			b.NewTasks(1, func(ctx context.Context, _ int) error {
				if err := ifo.MoveTo(ctx); err != nil {
					return err
				}
				return ifo.Schedule(ctx, p.NewTasks(tasks, func(ctx context.Context, i int) error {
					if i > 0 {
						t.Errorf("p task %d ran, want it dropped", i)
						return nil
					}
					return waitCanceled(started, cut)(ctx, i)
				})) // returns without joining
			}),
		)
		if err != nil {
			return err
		}
		return fo.Wait(ctx)
	})
	if !runFailedWith(err, boom) {
		t.Fatalf("Run = %v, want boom", err)
	}

	inP, inIfo := log.of(p), log.of(ifo)
	if len(inP) != 1 || len(inIfo) != 1 {
		t.Fatalf("releases: %d of p, %d of ifo; want 1 and 1", len(inP), len(inIfo))
	}
	if e := inP[0]; !errors.Is(e.Err, cut) || (e.Err == nil) != (e.Cause == nil) {
		t.Errorf("p: Err %v, Cause %v; want %v, and a Cause only with an Err", e.Err, e.Cause, cut)
	}
	e := inIfo[0]
	var te TaskError
	if e.Err == nil || !errors.As(e.Cause, &te) || te.Unit() != a || !errors.Is(e.Cause, boom) {
		t.Errorf("ifo, where b's child ended: Err %v, Cause %v; want an Err with a's TaskError as Cause",
			e.Err, e.Cause)
	}
	if cut != nil && !errors.Is(e.Err, cut) {
		t.Errorf("ifo: Err = %v, want the TaskError of p", e.Err)
	}
}

// TestObserverReleasedCauseUnjoinedFailureThenAbort: lane work whose own task failed before a shutdown and which then
// returns the abort ends with that task's error and no Cause: the failure did not follow from the shutdown.
func TestObserverReleasedCauseUnjoinedFailureThenAbort(t *testing.T) {
	failed := errors.New("failed")
	log := newReleaseLog()
	c := New(WithDrainTimeout(0), WithObserver(log.observer())) // cancel in-flight items at once
	fo := c.AddFanOut(WithName("fo"))
	l := fo.AddLane(WithName("l"))
	ls := l.AddStage(WithName("ls"))

	ready := make(chan struct{})
	stop, done := runAsync(c, func(ctx context.Context) error {
		if itemNo(ctx) != 1 {
			<-ctx.Done()
			return nil
		}
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		err := fo.Schedule(ctx, l.NewTasks(1, func(ctx context.Context, _ int) error {
			if err := ls.MoveTo(ctx); err != nil {
				return err
			}
			w := ls.RetainFor(ctx, func(context.Context) error { return failed })
			<-w.Finished() // failed, not joined
			close(ready)
			<-ctx.Done()
			return context.Cause(ctx) // the abort
		}))
		if err != nil {
			return err
		}
		return fo.Wait(ctx)
	})
	<-ready
	stop(errors.New("stop"))
	recvErr(t, "Run", done)

	inLs := log.of(ls)
	if len(inLs) != 1 {
		t.Fatalf("releases of ls: %d, want 1", len(inLs))
	}
	if e := inLs[0]; !errors.Is(e.Err, failed) || e.Cause != nil {
		t.Errorf("ls, where the lane work ended: Err %v, Cause %v; want failed, nil", e.Err, e.Cause)
	}
}

// TestObserverReleasedCauseRetainForRefused: a RetainFor refused because the context of the call was canceled, not
// the item's, fails the item with no Cause: nothing else stopped it.
func TestObserverReleasedCauseRetainForRefused(t *testing.T) {
	mine := errors.New("mine")
	log := newReleaseLog()
	c := New(WithObserver(log.observer()))
	s := c.AddStage(WithName("s"))

	err := runOnce(t, c, func(ctx context.Context) error {
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		callCtx, cancel := context.WithCancelCause(ctx)
		cancel(mine)
		_ = s.RetainFor(callCtx, func(context.Context) error {
			t.Error("the task ran, want it refused")
			return nil
		})
		return nil // not joined: the refusal is the item's error
	})
	if !runFailedWith(err, mine) {
		t.Fatalf("Run = %v, want mine", err)
	}

	inS := log.of(s)
	if len(inS) != 1 {
		t.Fatalf("releases of s: %d, want 1", len(inS))
	}
	if e := inS[0]; !errors.Is(e.Err, mine) || e.Cause != nil {
		t.Errorf("s, where the item ended: Err %v, Cause %v; want mine, nil", e.Err, e.Cause)
	}
}

// TestObserverItemDoneReportsOutcome: ItemDone carries the item's outcome: nil, its own error, or the ShutdownError
// of an item the conveyor aborted.
func TestObserverItemDoneReportsOutcome(t *testing.T) {
	boom := errors.New("boom")
	var mu sync.Mutex
	var errs []error
	c := New(WithObserver(Observer{ItemDone: func(e ItemDoneEvent) {
		mu.Lock()
		errs = append(errs, e.Err)
		mu.Unlock()
	}}))
	s := c.AddStage(WithName("s")).SetLimit(3)

	third := make(chan struct{})
	err := c.Run(context.Background(), func(ctx context.Context) error {
		no, _ := ItemNoFromContext(ctx)
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		switch no {
		case 1:
			return nil
		case 2:
			<-third // fail only once item 3 is inside s, so the failure aborts it
			return boom
		default:
			if no == 3 {
				close(third)
			}
			<-ctx.Done()
			return context.Cause(ctx)
		}
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want boom", err)
	}

	mu.Lock()
	defer mu.Unlock()
	var clean, failed, aborted int
	for _, e := range errs {
		var se ShutdownError
		switch {
		case e == nil:
			clean++
		case errors.As(e, &se): // first: an abort wraps the failure that began the shutdown
			aborted++
		case errors.Is(e, boom):
			failed++
		default:
			t.Errorf("unexpected item outcome %v", e)
		}
	}
	if clean != 1 || failed != 1 || aborted < 1 {
		t.Errorf("item outcomes: %d clean, %d failed, %d aborted, want 1, 1 and at least 1", clean, failed, aborted)
	}
}

// TestObserversRunInOptionOrder: several WithObserver options all get every event, in option order; an observer
// passed twice is called twice; and the hooks are copied by the option, so a later change of the struct is not seen.
func TestObserversRunInOptionOrder(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	var s Stage
	named := func(name string) Observer {
		return Observer{Occupied: func(e OccupiedEvent) {
			if e.Unit == s {
				mu.Lock()
				calls = append(calls, name)
				mu.Unlock()
			}
		}}
	}
	a, b := named("a"), named("b")
	c := New(WithObserver(a), WithObserver(b), WithObserver(a), WithObserver(Observer{}))
	a.Occupied = nil // too late: New has the hook
	s = c.AddStage(WithName("s"))

	err := runOnce(t, c, func(ctx context.Context) error { return s.MoveTo(ctx) })
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"a", "b", "a"}; !slices.Equal(calls, want) {
		t.Fatalf("hook calls for the one entry to s = %v, want %v", calls, want)
	}
}

// TestObserverPanicLosesNoEvent: a hook that panics does not stop the delivery — the other observers still get that
// event and the ones after it — and then the panic goes on to the caller. The conveyor stays usable.
func TestObserverPanicLosesNoEvent(t *testing.T) {
	boom := errors.New("hook boom")
	var s Stage
	var once atomic.Bool
	panicky := Observer{Occupied: func(e OccupiedEvent) {
		if e.Unit == s && once.CompareAndSwap(false, true) {
			panic(boom)
		}
	}}
	var start Unit
	var startReleases atomic.Int64
	countStart := Observer{Released: func(e ReleasedEvent) {
		if e.Unit == start {
			startReleases.Add(1)
		}
	}}
	rec := &obsRec{occupied: map[Unit]*obsGauge{}, queued: map[Unit]*obsGauge{}}
	c := New(WithObserver(panicky), WithObserver(rec.observer()), WithObserver(countStart))
	start = c.StartingStage()
	s = c.AddStage(WithName("s"))
	next := c.AddStage(WithName("next"))

	var recovered any
	var sawEntry obsGauge
	err := runOnce(t, c, func(ctx context.Context) (err error) {
		func() {
			defer func() { recovered = recover() }()
			err = s.MoveTo(ctx)
		}()
		// The entry to s also released the start stage: both events are in one delivery, the release after the panic.
		sawEntry = rec.occ(s)
		// Counted, not read from the occupancy sum: the next item may already be in the start stage.
		if got := startReleases.Load(); got != 1 {
			t.Errorf("start stage releases after the item moved on: %d, want 1 — the event after the panic was lost", got)
		}
		return next.MoveTo(ctx)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	if recovered != boom {
		t.Fatalf("MoveTo panicked with %v, want the hook's own panic value", recovered)
	}
	if sawEntry.cur != 1 {
		t.Errorf("the second observer saw %+v for s, want the entry the first one panicked on", sawEntry)
	}
	rec.assertBalanced(t)
}

// TestObserverMayCallTheConveyor: hooks run with no internal lock held, so they may call the conveyor's own methods,
// including those that take the run's lock.
func TestObserverMayCallTheConveyor(t *testing.T) {
	var c Conveyor
	var s Stage
	var calls atomic.Int64
	c = New(WithObserver(Observer{
		Occupied: func(e OccupiedEvent) {
			calls.Add(1)
			_ = c.DebugUnitOccupants()
			if e.Unit == s {
				s.SetLimit(s.Limit() + 1)
				s.SetQueueSize(1)
			}
		},
		Released:       func(ReleasedEvent) { c.SetItemLimit(8) },
		WorkersChanged: func(WorkersEvent) { _ = c.DebugUnitOccupants() },
	}))
	s = c.AddStage(WithName("s"))

	if !within(t, "a run whose hooks call the conveyor", func() {
		runNOK(t, c, 10, func(ctx context.Context, no int64) error { return s.MoveTo(ctx) })
	}) {
		return
	}
	if calls.Load() == 0 {
		t.Fatal("no hook was called")
	}
	if s.Limit() < 2 {
		t.Fatalf("s limit = %d, want it raised by the hook", s.Limit())
	}
}

// TestBlockedObserverDoesNotHoldTheLock: while a hook is stuck, only the goroutine that called it stands still. The
// run's lock is free, so the items ahead finish, the items behind still enter the nodes that have room, and the
// conveyor's own methods return.
func TestBlockedObserverDoesNotHoldTheLock(t *testing.T) {
	const stuckItem = 5
	var s Stage
	var entries atomic.Int64
	stuck := make(chan struct{})
	release := make(chan struct{})
	c := New(WithObserver(Observer{Occupied: func(e OccupiedEvent) {
		// Entry to s is in item order, so the 5th entry is item 5's.
		if e.Unit == s && entries.Add(1) == stuckItem {
			close(stuck)
			<-release
		}
	}}))
	s = c.AddStage(WithName("s")).SetLimit(3)
	commit := c.AddStage(WithName("commit"))

	var committed atomic.Int64
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		done <- c.Run(ctx, func(ic context.Context) error {
			if err := s.MoveTo(ic); err != nil {
				return err
			}
			if err := commit.MoveTo(ic); err != nil {
				return err
			}
			committed.Add(1)
			return nil
		})
	}()

	select {
	case <-stuck:
	case <-time.After(10 * time.Second):
		t.Fatal("the hook was never called for item 5")
	}
	ok := within(t, "the conveyor's work next to a stuck hook", func() {
		waitFor(t, "the items ahead of the stuck one to finish", func() bool { return committed.Load() == stuckItem-1 })
		// Item 5 holds its slot in s (its hook runs after the entry), and items 6 and 7 enter next to it.
		waitFor(t, "the items behind to fill s", func() bool { return occupancyOf(c, s) == 3 })
		_ = c.DebugUnitOccupants()
		s.SetLimit(4)
		waitFor(t, "one more item to enter s after the raise", func() bool { return occupancyOf(c, s) == 4 })
	})
	if got := committed.Load(); got != stuckItem-1 {
		t.Errorf("%d items committed while item 5's hook is stuck, want %d: order holds the rest back", got, stuckItem-1)
	}
	close(release)
	if !ok {
		return
	}
	waitFor(t, "the conveyor to go on after the hook returned", func() bool { return committed.Load() >= 20 })
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestBlockedItemDoneHookStopsNothing: an item's last events are delivered after it has left everything, so a hook
// stuck there keeps one worker goroutine busy and nothing else: the following items run to the end. Run returns once
// the hook has.
func TestBlockedItemDoneHookStopsNothing(t *testing.T) {
	var first atomic.Bool
	stuck := make(chan struct{})
	release := make(chan struct{})
	c := New(WithObserver(Observer{ItemDone: func(ItemDoneEvent) {
		if first.CompareAndSwap(false, true) {
			close(stuck)
			<-release
		}
	}}))
	s := c.AddStage(WithName("s"))
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool")).SetLimit(2)
	commit := c.AddStage(WithName("commit"))

	var committed atomic.Int64
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		done <- c.Run(ctx, func(ic context.Context) error {
			if err := s.MoveTo(ic); err != nil {
				return err
			}
			err := fo.MoveTo(ic)
			if err == nil {
				err = fo.Schedule(ic, pool.NewTasks(2, func(context.Context, int) error { return nil }))
			}
			if err != nil {
				return err
			}
			if err := commit.MoveTo(ic); err != nil {
				return err
			}
			committed.Add(1)
			return nil
		})
	}()

	select {
	case <-stuck:
	case <-time.After(10 * time.Second):
		t.Fatal("the ItemDone hook was never called")
	}
	within(t, "the items after the one whose hook is stuck", func() {
		waitFor(t, "200 more items to commit", func() bool { return committed.Load() >= 200 })
	})
	cancel()
	close(release)
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the hook did")
	}
}

// TestRunWaitsForHooksOnOtherGoroutines: Run returns only after every hook has, also a hook called on a goroutine
// the conveyor does not own. Here a Retain release called from a goroutine of the test delivers the Released event,
// and its hook is stuck while the run shuts down: all workers are gone, and Run still waits.
func TestRunWaitsForHooksOnOtherGoroutines(t *testing.T) {
	var s Stage
	var first atomic.Bool
	stuck := make(chan struct{})
	release := make(chan struct{})
	c := New(WithObserver(Observer{Released: func(e ReleasedEvent) {
		if e.Unit == s && first.CompareAndSwap(false, true) {
			close(stuck)
			<-release
		}
	}}))
	s = c.AddStage(WithName("s"))
	next := c.AddStage(WithName("next"))

	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		done <- c.Run(ctx, func(ic context.Context) error {
			if no, _ := ItemNoFromContext(ic); no != 1 {
				return nil
			}
			if err := s.MoveTo(ic); err != nil {
				return err
			}
			rel := s.Retain(ic)
			if err := next.MoveTo(ic); err != nil {
				return err
			}
			go rel() // frees s, so this goroutine delivers the Released event
			<-stuck
			return nil
		})
	}()

	select {
	case <-stuck:
	case <-time.After(10 * time.Second):
		t.Fatal("the Released hook was never called for s")
	}
	cancel()
	// 0 workers: Run has nothing left to wait for but the hook. (Also 0 once Run has returned; the check below
	// catches that.)
	waitFor(t, "the workers to exit", func() bool { return liveWorkers(c) == 0 })
	select {
	case err := <-done:
		t.Fatalf("Run returned %v while a hook was still running", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after the hook did")
	}
}

// TestObserverPanicWhileWaiting: a hook may be called from inside a node method that goes on to wait, not only at its
// end. A panic there also reaches the caller of the method and leaves the run's lock in order: the conveyor goes on
// and the other observer's sums stay exact.
func TestObserverPanicWhileWaiting(t *testing.T) {
	boom := errors.New("hook boom")
	var once atomic.Bool
	queued := make(chan struct{})
	panicky := Observer{Queued: func(QueueEvent) {
		if once.CompareAndSwap(false, true) {
			close(queued)
			panic(boom)
		}
	}}
	rec := &obsRec{occupied: map[Unit]*obsGauge{}, queued: map[Unit]*obsGauge{}}
	c := New(WithObserver(panicky), WithObserver(rec.observer()))
	s := c.AddStage(WithName("s")).SetQueueSize(1)

	var recovered atomic.Value
	ok := within(t, "a run with a hook that panics before a wait", func() {
		runNOK(t, c, 10, func(ctx context.Context, no int64) (err error) {
			func() {
				defer func() {
					if p := recover(); p != nil {
						recovered.Store(p)
					}
				}()
				err = s.MoveTo(ctx) // item 2 steps into the waiting room: the Queued hook runs before it waits
			}()
			if no == 1 {
				select {
				case <-queued: // keep s busy until item 2 has to queue
				case <-ctx.Done():
				}
			}
			return err
		})
	})
	if !ok {
		return
	}
	if got := recovered.Load(); got != boom {
		t.Fatalf("MoveTo panicked with %v, want the hook's own panic value", got)
	}
	rec.assertBalanced(t)
}

// TestObserverGoexitLosesNoEvent: a hook that ends its goroutine with runtime.Goexit (t.FailNow does) still does not
// cut the delivery short: the other hooks get that event and the ones after it.
func TestObserverGoexitLosesNoEvent(t *testing.T) {
	var got []int
	o := &observers{}
	o.add(Observer{Queued: func(e QueueEvent) {
		if e.Queued == 1 {
			runtime.Goexit()
		}
	}})
	o.add(Observer{Queued: func(e QueueEvent) { got = append(got, e.Queued) }})
	u := implOf(New()).units[0]
	evs := []obsEvent{{kind: obsQueued, unit: u, level: 1}, {kind: obsQueued, unit: u, level: 2}}

	done := make(chan struct{})
	go func() {
		defer close(done)
		var pos obsPos
		o.deliver(evs, &pos)
		t.Error("deliver returned after a hook called Goexit")
	}()
	<-done
	if want := []int{1, 2}; !slices.Equal(got, want) {
		t.Fatalf("the second observer got the events %v, want %v", got, want)
	}
}

// TestWorkerStartHookDoesNotStandBy: the start of a worker is reported by the worker that created an item, not by the
// new worker itself. So while that hook is stuck, the new worker has arrived and stands by for the next item; were it
// in the hook, it would still count as on its way and nobody would create items.
func TestWorkerStartHookDoesNotStandBy(t *testing.T) {
	var first atomic.Bool
	stuck := make(chan struct{})
	release := make(chan struct{})
	c := New(WithObserver(Observer{WorkersChanged: func(e WorkersEvent) {
		// Live 2 is the worker started for the item after item 1.
		if e.Delta > 0 && e.Live == 2 && first.CompareAndSwap(false, true) {
			close(stuck)
			<-release
		}
	}}))
	s := c.AddStage(WithName("s")).SetLimit(4)

	var finished atomic.Int64
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		done <- c.Run(ctx, func(ic context.Context) error {
			defer finished.Add(1)
			return s.MoveTo(ic)
		})
	}()

	select {
	case <-stuck:
	case <-time.After(10 * time.Second):
		t.Fatal("the WorkersChanged hook was never called for the second worker")
	}
	ok := within(t, "the new worker next to a stuck hook", func() {
		waitFor(t, "the new worker to stand by", func() bool { return idleOf(c) == 1 })
	})
	close(release)
	if !ok {
		return
	}
	waitFor(t, "the conveyor to go on after the hook returned", func() bool { return finished.Load() >= 50 })
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestObserverDeclinedTryMoveToReportsNothing: a TryMoveTo that does not enter changes nothing, so it reports no
// event: not for the stage, and not for its waiting room, which TryMoveTo never uses.
func TestObserverDeclinedTryMoveToReportsNothing(t *testing.T) {
	c, rec := newObserved()
	s := c.AddStage(WithName("s")).SetQueueSize(1)

	inside := make(chan struct{})
	tried := make(chan struct{})
	var entered atomic.Bool
	var occ, queue, start obsGauge
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		switch no {
		case 1:
			if err := s.MoveTo(ctx); err != nil {
				return err
			}
			close(inside)
			select {
			case <-tried:
			case <-ctx.Done():
			}
		case 2:
			<-inside
			ok, err := s.TryMoveTo(ctx)
			entered.Store(ok)
			occ, queue, start = rec.occ(s), rec.queue(s), rec.occ(c.StartingStage())
			close(tried)
			return err
		}
		return nil
	})
	if entered.Load() {
		t.Fatal("TryMoveTo entered a full stage")
	}
	if want := (obsGauge{cur: 1, peak: 1}); occ != want {
		t.Errorf("s after the declined TryMoveTo: %+v, want %+v (item 1 only)", occ, want)
	}
	if queue != (obsGauge{}) {
		t.Errorf("waiting room of s after the declined TryMoveTo: %+v, want no event", queue)
	}
	if start.cur != 1 {
		t.Errorf("start stage after the declined TryMoveTo: %+v, want cur 1 (item 2 stays there)", start)
	}
}

// TestSlowObserverRunsInParallel: hooks of different items run at the same time. The first hooks do not return
// until two of them are inside at once; with the hooks called under the lock that would never happen.
func TestSlowObserverRunsInParallel(t *testing.T) {
	var work Stage
	var inside atomic.Int64
	var once sync.Once
	var alone atomic.Bool
	together := make(chan struct{})
	c := New(WithObserver(Observer{Occupied: func(e OccupiedEvent) {
		if e.Unit != work {
			return
		}
		defer inside.Add(-1)
		if inside.Add(1) >= 2 {
			once.Do(func() { close(together) })
		}
		select {
		case <-together:
		case <-time.After(10 * time.Second):
			alone.Store(true)
		}
	}}))
	work = c.AddStage(WithName("work")).SetLimit(4)
	commit := c.AddStage(WithName("commit"))

	runNOK(t, c, 20, func(ctx context.Context, no int64) error {
		if err := work.MoveTo(ctx); err != nil {
			return err
		}
		return commit.MoveTo(ctx)
	})
	if alone.Load() {
		t.Fatal("a hook never ran next to the hook of another item")
	}
}

// TestNoObserverRecordsNothing: without an observer the run keeps none of the observer's state: no event buffer, no
// clock reading and no per-item timestamps.
func TestNoObserverRecordsNothing(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s"))
	var bad atomic.Value
	runNOK(t, c, 5, func(ctx context.Context, no int64) error {
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		it := itemOf(ctx)
		r := it.run
		r.mu.Lock()
		defer r.mu.Unlock()
		switch {
		case r.obs != nil:
			bad.Store("the run has observers")
		case r.events != nil:
			bad.Store("an event buffer was taken")
		case r.obsNow() != 0:
			bad.Store("the clock was read")
		case it.times != nil || it.startedAt != 0:
			bad.Store("the item has timestamps")
		}
		return nil
	})
	if what := bad.Load(); what != nil {
		t.Fatalf("with no observer: %v", what)
	}
}

// benchObserved drives b.N items through a stage of limit 8, a pool and a commit stage, with the given options.
func benchObserved(b *testing.B, opts ...Option) {
	c := New(opts...)
	work := c.AddStage(WithName("work")).SetLimit(8)
	fo := c.AddFanOut(WithName("fo")).SetLimit(8)
	pool := fo.AddPool(WithName("pool")).SetLimit(8)
	commit := c.AddStage(WithName("commit"))
	noop := func(context.Context) error { return nil }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var done atomic.Int64

	b.ReportAllocs()
	b.ResetTimer()
	_ = c.Run(ctx, func(ic context.Context) error {
		if err := work.MoveTo(ic); err != nil {
			return err
		}
		err := fo.MoveTo(ic)
		if err == nil {
			err = fo.Schedule(ic, pool.NewTask(noop))
		}
		if err != nil {
			return err
		}
		if err := commit.MoveTo(ic); err != nil {
			return err
		}
		if done.Add(1) >= int64(b.N) {
			cancel()
		}
		return nil
	})
	b.StopTimer()
}

// BenchmarkObserver measures what an Observer costs per item (about 13 events each), and that slow hooks overlap:
//   - none: no observer, the baseline;
//   - counting: every hook set, each one atomic add — the cost of recording and delivery;
//   - slow1ms: one hook sleeps 1ms on every entry to the stage of limit 8. Under the lock that would be at least
//     1ms per item; next to each other it is about an eighth.
func BenchmarkObserver(b *testing.B) {
	b.Run("none", func(b *testing.B) { benchObserved(b) })
	b.Run("counting", func(b *testing.B) {
		var n atomic.Int64
		benchObserved(b, WithObserver(Observer{
			ItemStarted:    func(ItemStartedEvent) { n.Add(1) },
			ItemDone:       func(ItemDoneEvent) { n.Add(1) },
			Queued:         func(QueueEvent) { n.Add(1) },
			Dequeued:       func(QueueEvent) { n.Add(1) },
			Occupied:       func(OccupiedEvent) { n.Add(1) },
			Released:       func(ReleasedEvent) { n.Add(1) },
			WorkersChanged: func(WorkersEvent) { n.Add(1) },
		}))
		b.ReportMetric(float64(n.Load())/float64(b.N), "events/op")
	})
	b.Run("slow1ms", func(b *testing.B) {
		benchObserved(b, WithObserver(Observer{Occupied: func(e OccupiedEvent) {
			if e.Unit.String() == "work" {
				time.Sleep(time.Millisecond)
			}
		}}))
	})
}
