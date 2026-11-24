package conveyor

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
)

// A DynamicWeight is a move option only: a task's weight must be known before the task is pulled.
var _ MoveOption = NewDynamicWeight(1)

// weighedNode is what a Stage and a FanOut share for a weighted entry.
type weighedNode interface {
	Unit
	mover
}

// eachWeighedNode runs test once with a stage and once with a fan-out, both named "node" and of the given limit.
func eachWeighedNode(t *testing.T, limit int, test func(t *testing.T, c Conveyor, rec *obsRec, node weighedNode)) {
	t.Run("stage", func(t *testing.T) {
		c, rec := newObserved()
		test(t, c, rec, c.AddStage(WithName("node")).SetLimit(limit))
	})
	t.Run("fan-out", func(t *testing.T) {
		c, rec := newObserved()
		test(t, c, rec, c.AddFanOut(WithName("node")).SetLimit(limit))
	})
}

// TestDynamicWeightPanicsOutOfRange: a weight below 1 is a programmer error at the constructor and at Set, and so is
// a nil DynamicWeight passed to a move. A refused Set changes nothing.
func TestDynamicWeightPanicsOutOfRange(t *testing.T) {
	for _, w := range []int{0, -1} {
		assertPanics(t, errInvalidValue, func() { NewDynamicWeight(w) })
		d := NewDynamicWeight(3)
		assertPanics(t, errInvalidValue, func() { d.Set(w) })
		if got := d.Weight(); got != 3 {
			t.Errorf("Weight() after the refused Set(%d) = %d, want 3", w, got)
		}
	}
	c := New()
	s := c.AddStage(WithName("s"))
	err := runOnce(t, c, func(ctx context.Context) error {
		var none *DynamicWeight
		assertPanics(t, errInvalidValue, func() { _ = s.MoveTo(ctx, none) })
		return s.MoveTo(ctx) // the panic left the item where it was
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestDynamicWeightIsTakenAtEntry: a stage and a fan-out take the weight the DynamicWeight has when the item enters.
// From then on Set changes nothing: the node keeps what it took, Weight returns it, and the Observer reports it.
func TestDynamicWeightIsTakenAtEntry(t *testing.T) {
	eachWeighedNode(t, 10, func(t *testing.T, c Conveyor, rec *obsRec, node weighedNode) {
		err := runOnce(t, c, func(ctx context.Context) error {
			w := NewDynamicWeight(2)
			w.Set(4)
			if err := node.MoveTo(ctx, w); err != nil {
				return err
			}
			if occ := occupancyOf(c, node); occ != 4 {
				t.Errorf("occupancy after the entry = %d, want 4: the weight set before the move", occ)
			}
			w.Set(9)
			if occ := occupancyOf(c, node); occ != 4 {
				t.Errorf("occupancy after a Set inside the node = %d, want 4 (unchanged)", occ)
			}
			if got := w.Weight(); got != 4 {
				t.Errorf("Weight() after a Set inside the node = %d, want 4: what the node took", got)
			}
			return nil
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run failed: %v", err)
		}
		if peak := rec.occ(node).peak; peak != 4 {
			t.Errorf("observed peak = %d, want 4", peak)
		}
		rec.assertBalanced(t)
	})
}

// TestDynamicWeightLoweredAdmitsWaitingItem: Set wakes a waiting MoveTo. Item 2 does not fit next to item 1, and
// item 1 leaves only once item 2 is in, so nothing but the lower weight can admit it.
func TestDynamicWeightLoweredAdmitsWaitingItem(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(4)

	w := NewDynamicWeight(2)
	entered := make(chan struct{})
	go func() {
		waitFor(t, "item 2 to wait at the door of s", func() bool { return parkedOf(c) == 1 })
		w.Set(1)
	}()
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			if err := s.MoveTo(ctx, WithWeight(3)); err != nil {
				return err
			}
			<-entered
			return nil
		}
		if err := s.MoveTo(ctx, w); err != nil {
			return err
		}
		if occ := occupancyOf(c, s); occ != 4 {
			t.Errorf("s occupancy = %d, want 4: item 1's 3 and the lowered weight 1", occ)
		}
		if got := w.Weight(); got != 1 {
			t.Errorf("Weight() = %d, want 1", got)
		}
		close(entered)
		return nil
	})
}

// TestDynamicWeightGrownKeepsItemWaiting: a weight raised while the item waits is the one that must fit. Item 3
// would fit with its first weight once item 1 leaves; raised to 3 it waits for item 2 as well, and enters with 3.
func TestDynamicWeightGrownKeepsItemWaiting(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(4)

	w := NewDynamicWeight(2)
	release1, release2 := make(chan struct{}), make(chan struct{})
	var entered3 atomic.Bool
	go func() {
		waitFor(t, "item 3 to wait at the door of s", func() bool { return parkedOf(c) == 1 })
		w.Set(3)
		close(release1)
		waitFor(t, "item 1 to leave s", func() bool { return occupancyOf(c, s) == 2 })
		if entered3.Load() {
			t.Error("item 3 entered next to item 2: weight 3 does not fit in the 2 that are left")
		}
		close(release2)
	}()
	runNOK(t, c, 3, func(ctx context.Context, no int64) error {
		if no < 3 {
			if err := s.MoveTo(ctx, WithWeight(2)); err != nil {
				return err
			}
			if no == 1 {
				<-release1
			} else {
				<-release2
			}
			return nil
		}
		if err := s.MoveTo(ctx, w); err != nil {
			return err
		}
		entered3.Store(true)
		if got := w.Weight(); got != 3 {
			t.Errorf("Weight() after the entry = %d, want 3: the weight set while the item waited", got)
		}
		if occ := occupancyOf(c, s); occ != 3 {
			t.Errorf("s occupancy = %d, want 3: item 3 alone, with the raised weight", occ)
		}
		return nil
	})
}

// TestDynamicWeightInWaitingRoom: the weight stays dynamic while the item stands in a waiting room. A move that
// fails there leaves the DynamicWeight usable; the retry waits with the raised weight and enters once it is lowered.
func TestDynamicWeightInWaitingRoom(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(3).SetQueueSize(1)

	w := NewDynamicWeight(2)
	retrying, entered := make(chan struct{}), make(chan struct{})
	go func() {
		<-retrying
		waitFor(t, "item 2 to wait again in front of s", func() bool { return parkedOf(c) == 1 })
		w.Set(1)
	}()
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			if err := s.MoveTo(ctx, WithWeight(2)); err != nil {
				return err
			}
			<-entered
			return nil
		}
		dctx, dcancel := context.WithCancel(ctx)
		defer dcancel()
		go func() {
			waitFor(t, "item 2 to step into the waiting room", func() bool { return queueOccupancy(c, s) == 1 })
			dcancel()
		}()
		if err := s.MoveTo(dctx, w); !errors.Is(err, context.Canceled) {
			t.Errorf("MoveTo with the canceled call context = %v, want Canceled", err)
		}
		w.Set(3) // the failed move did not fix the weight
		if got := w.Weight(); got != 3 {
			t.Errorf("Weight() after the failed move and Set(3) = %d, want 3", got)
		}
		close(retrying)
		if err := s.MoveTo(ctx, w); err != nil {
			return err
		}
		if occ := occupancyOf(c, s); occ != 3 {
			t.Errorf("s occupancy = %d, want 3: item 1's 2 and the lowered weight 1", occ)
		}
		if got := queueOccupancy(c, s); got != 0 {
			t.Errorf("s waiting room holds %d after the item entered, want 0", got)
		}
		close(entered)
		return nil
	})
}

// TestDynamicWeightTryMoveTo: TryMoveTo reads the weight at the call. Declined, it leaves the DynamicWeight usable,
// so the item may lower it and try again; the try that enters fixes it.
func TestDynamicWeightTryMoveTo(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(3)

	tried := make(chan struct{})
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			if err := s.MoveTo(ctx, WithWeight(2)); err != nil {
				return err
			}
			<-tried
			return nil
		}
		defer close(tried)
		w := NewDynamicWeight(2)
		ok, err := s.TryMoveTo(ctx, w)
		if err != nil {
			return err
		}
		if ok {
			t.Error("weight 2 entered next to a weight of 2 in a stage of limit 3")
			return nil
		}
		w.Set(1)
		if ok, err = s.TryMoveTo(ctx, w); err != nil {
			return err
		}
		if !ok {
			t.Error("the lowered weight 1 was declined although it fits")
			return nil
		}
		w.Set(5)
		if got := w.Weight(); got != 1 {
			t.Errorf("Weight() after a Set inside the stage = %d, want 1", got)
		}
		if occ := occupancyOf(c, s); occ != 3 {
			t.Errorf("s occupancy = %d, want 3", occ)
		}
		return nil
	})
}

// TestDynamicWeightServesOneEntry: once an item has entered with a DynamicWeight, passing it to another move panics
// and leaves the item where it was.
func TestDynamicWeightServesOneEntry(t *testing.T) {
	c := New()
	a := c.AddStage(WithName("a")).SetLimit(4)
	b := c.AddStage(WithName("b")).SetLimit(4)

	err := runOnce(t, c, func(ctx context.Context) error {
		w := NewDynamicWeight(2)
		if err := a.MoveTo(ctx, w); err != nil {
			return err
		}
		assertPanics(t, errWeightReused, func() { _ = b.MoveTo(ctx, w) })
		assertPanics(t, errWeightReused, func() { _, _ = b.TryMoveTo(ctx, w) })
		if occ := occupancyOf(c, b); occ != 0 {
			t.Errorf("b occupancy after the refused moves = %d, want 0", occ)
		}
		if err := b.MoveTo(ctx); err != nil {
			return err
		}
		if a, b := occupancyOf(c, a), occupancyOf(c, b); a != 0 || b != 1 {
			t.Errorf("occupancy after the plain move: a=%d b=%d, want 0 and 1", a, b)
		}
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestDynamicWeightInUseByAnotherMove: a DynamicWeight that a MoveTo is waiting with cannot serve another move. The
// refused move changes nothing for the waiting one: a Set still wakes it.
func TestDynamicWeightInUseByAnotherMove(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(3).SetQueueSize(1)

	w := NewDynamicWeight(2)
	entered := make(chan struct{})
	runNOK(t, c, 3, func(ctx context.Context, no int64) error {
		switch no {
		case 1:
			if err := s.MoveTo(ctx, WithWeight(2)); err != nil {
				return err
			}
			<-entered
			return nil
		case 2:
			// Waits in the room, which frees the starting stage for item 3.
			if err := s.MoveTo(ctx, w); err != nil {
				return err
			}
			if got := w.Weight(); got != 1 {
				t.Errorf("Weight() = %d, want 1", got)
			}
			close(entered)
			return nil
		}
		assertPanics(t, errWeightReused, func() { _ = s.MoveTo(ctx, w) })
		assertPanics(t, errWeightReused, func() { _, _ = s.TryMoveTo(ctx, w) })
		w.Set(1) // item 2 still waits with it, and nothing else can admit it
		<-entered
		return nil
	})
}

// TestDynamicWeightLastWeightOptionWins: WithWeight and a DynamicWeight both set the item's weight, so the last one
// passed counts. A DynamicWeight overridden by a later WithWeight is not used at all and stays free.
func TestDynamicWeightLastWeightOptionWins(t *testing.T) {
	c := New()
	a := c.AddStage(WithName("a")).SetLimit(10)
	b := c.AddStage(WithName("b")).SetLimit(10)

	err := runOnce(t, c, func(ctx context.Context) error {
		w := NewDynamicWeight(5)
		if err := a.MoveTo(ctx, w, WithWeight(2)); err != nil {
			return err
		}
		if occ := occupancyOf(c, a); occ != 2 {
			t.Errorf("a occupancy = %d, want 2: WithWeight came last", occ)
		}
		w.Set(7)
		if got := w.Weight(); got != 7 {
			t.Errorf("Weight() = %d, want 7: the overridden DynamicWeight was not used", got)
		}
		if err := b.MoveTo(ctx, WithWeight(2), w); err != nil {
			return err
		}
		if occ := occupancyOf(c, b); occ != 7 {
			t.Errorf("b occupancy = %d, want 7: the DynamicWeight came last", occ)
		}
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestDynamicWeightConcurrentSet: every item's weight is changed from another goroutine, up and down, while the item
// waits to enter a busy stage. No item is lost or left waiting, the stage never holds two items above its limit, the
// weight an item reports is the one the stage took, and a Set after the entry never changes it.
func TestDynamicWeightConcurrentSet(t *testing.T) {
	const (
		limit = 6
		items = 100
	)
	var overLimit, observed atomic.Int64
	var s Stage
	c, rec := newObserved(WithObserver(Observer{
		Occupied: func(e OccupiedEvent) {
			if e.Unit != Unit(s) {
				return
			}
			observed.Add(int64(e.Weight))
			if e.Occupied > limit && e.Occupied != e.Weight {
				overLimit.Add(1)
			}
		},
	}))
	s = c.AddStage(WithName("s")).SetLimit(limit)
	out := c.AddStage(WithName("out")) // limit 1: items pile up in s

	var taken atomic.Int64
	runNOK(t, c, items, func(ctx context.Context, no int64) error {
		w := NewDynamicWeight(1 + int(no)%5)
		stop, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			for i := int(no); ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				w.Set(1 + i%7) // 7 is above the limit: admitted alone
				runtime.Gosched()
			}
		}()
		err := s.MoveTo(ctx, w)
		got := w.Weight()
		runtime.Gosched() // let a few Set calls come after the entry
		close(stop)
		<-stopped
		if err != nil {
			return err
		}
		if after := w.Weight(); after != got {
			t.Errorf("item %d: Weight() changed from %d to %d after the entry", no, got, after)
		}
		taken.Add(int64(got))
		if err := out.MoveTo(ctx); err != nil {
			return err
		}
		runtime.Gosched()
		return nil
	})

	if n := overLimit.Load(); n != 0 {
		t.Errorf("s held two or more items above its limit %d times", n)
	}
	if o, k := observed.Load(), taken.Load(); o != k {
		t.Errorf("the Observer saw weight %d enter s, the items report %d", o, k)
	}
	rec.assertBalanced(t)
}

// TestDynamicWeightGrowsBatchWhileNextStageIsFull is the pattern the option exists for (docs/patterns.md): an item
// whose TryMoveTo is declined keeps reading in a RetainFor task on the starting stage while its MoveTo waits, and
// raises its weight with every message. The next item is not created while the reading goes on, and the node takes
// the batch size of the moment the item enters. The same holds for a fan-out as the next node.
func TestDynamicWeightGrowsBatchWhileNextStageIsFull(t *testing.T) {
	const maxBatch = 4 // also the node's limit: it counts messages
	eachWeighedNode(t, maxBatch, func(t *testing.T, c Conveyor, rec *obsRec, fetch weighedNode) {
		growBatchWhileFull(t, c, rec, fetch, maxBatch)
	})
}

func growBatchWhileFull(t *testing.T, c Conveyor, rec *obsRec, fetch weighedNode, maxBatch int) {

	in := make(chan int, 16)
	read := func(ctx context.Context) (int, error) {
		select {
		case m := <-in:
			return m, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	for m := range maxBatch {
		in <- m // item 1 finds a full batch buffered
	}

	var weight2 atomic.Pointer[DynamicWeight]
	release1 := make(chan struct{})
	batches := make([][]int, 2)
	go func() {
		waitFor(t, "item 1 to enter fetch", func() bool { return occupancyOf(c, fetch) == maxBatch })
		in <- 4 // item 2's first message
		waitFor(t, "item 2 to wait at the door of fetch", func() bool { return parkedOf(c) == 1 })
		in <- 5
		in <- 6
		waitFor(t, "item 2 to read while it waits", func() bool { return weight2.Load().Weight() == 3 })
		if n := inFlightOf(c); n != 2 {
			t.Errorf("%d items in flight while item 2 reads, want 2: the starting stage is kept", n)
		}
		close(release1)
	}()

	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		first, err := read(ctx)
		if err != nil {
			return err
		}
		batch := []int{first}
		for len(batch) < maxBatch && len(in) > 0 {
			batch = append(batch, <-in) // what is buffered
		}
		w := NewDynamicWeight(len(batch))
		if no == 2 {
			weight2.Store(w)
		}

		entered, err := fetch.TryMoveTo(ctx, w)
		if err != nil {
			return err
		}
		if entered != (no == 1) {
			t.Errorf("item %d: TryMoveTo = %v", no, entered)
		}
		if !entered {
			readCtx, stop := context.WithCancel(ctx)
			defer stop()
			more := c.StartingStage().RetainFor(ctx, func(context.Context) error {
				for len(batch) < maxBatch {
					m, err := read(readCtx)
					if err != nil {
						return nil // stopped: the item is in
					}
					batch = append(batch, m)
					w.Set(len(batch))
				}
				return nil
			})
			if err := fetch.MoveTo(ctx, w); err != nil {
				return err
			}
			stop()
			if err := more.Wait(ctx); err != nil {
				return err
			}
		}

		if occ := occupancyOf(c, fetch); occ != w.Weight() {
			t.Errorf("item %d: fetch occupancy = %d, Weight() = %d", no, occ, w.Weight())
		}
		if f, ok := fetch.(FanOut); ok {
			// The item's work at a fan-out: no tasks here. Until it is known, the item keeps the starting stage.
			if err := f.Schedule(ctx); err != nil {
				return err
			}
		}
		batches[no-1] = batch
		if no == 1 {
			<-release1
		}
		return nil
	})

	if want := [][]int{{0, 1, 2, 3}, {4, 5, 6}}; !slices.EqualFunc(batches, want, slices.Equal[[]int]) {
		t.Errorf("batches = %v, want %v", batches, want)
	}
	if got := weight2.Load().Weight(); got != 3 {
		t.Errorf("item 2 entered fetch with weight %d, want 3: its batch when item 1 left", got)
	}
	rec.assertBalanced(t)
}
