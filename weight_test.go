package conveyor

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
)

// WithWeight serves both constructors and moves.
var (
	_ TaskOption = WithWeight(1)
	_ MoveOption = WithWeight(1)
)

// holdUntil is a task that counts itself in g until release is closed or its context is done.
func holdUntil(g *gauge, release <-chan struct{}) TaskFunc {
	return func(ctx context.Context) error {
		return g.hold(func() error {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		})
	}
}

// TestWithWeightPanicsOutOfRange: a weight below 1 is a programmer error and panics at the WithWeight call itself.
func TestWithWeightPanicsOutOfRange(t *testing.T) {
	for _, w := range []int{0, -1} {
		assertPanics(t, errInvalidValue, func() { WithWeight(w) })
	}
}

// TestWeightedPoolTasksShareTheLimit: a pool's limit is a weight budget. With SetLimit(4), tasks of weight 2 run two
// at a time, and NewTasks gives every one of its callbacks the weight.
func TestWeightedPoolTasksShareTheLimit(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool")).SetLimit(4)

	release := make(chan struct{})
	g := &gauge{}
	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx, pool.NewTasks(3, func(tctx context.Context, _ int) error {
				return holdUntil(g, release)(tctx)
			}, WithWeight(2)))
		}
		if err != nil {
			return err
		}
		w := fo.Retain(ctx)
		waitFor(t, "two tasks to run", func() bool { return g.current() >= 2 })
		if occ := occupancyOf(c, pool); occ != 4 {
			t.Errorf("pool occupancy = %d, want 4: two tasks of weight 2", occ)
		}
		if cur := g.current(); cur != 2 {
			t.Errorf("%d tasks of weight 2 run in a pool of limit 4, want 2", cur)
		}
		if got := queuedOf(c, pool); got != 1 {
			t.Errorf("pool Queued = %d, want 1: the third task is still waiting", got)
		}
		close(release)
		<-w.Finished()
		return groupErr(w)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	if peak, entries := g.snapshot(); peak != 2 || entries != 3 {
		t.Fatalf("pool peak=%d entries=%d, want peak 2 and all 3 tasks", peak, entries)
	}
}

// TestWeightHeavierThanPoolLimitRunsAlone: a task heavier than the pool's limit is admitted when the pool is empty and
// keeps everything else out until it is done; Stats reports its real weight, over the limit.
func TestWeightHeavierThanPoolLimitRunsAlone(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool")).SetLimit(2)

	releaseHeavy, releaseLight := make(chan struct{}), make(chan struct{})
	heavy, light := &gauge{}, &gauge{}
	var stats Stats
	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx,
				pool.NewTask(holdUntil(heavy, releaseHeavy), WithWeight(5)),
				pool.NewTask(holdUntil(light, releaseLight)),
			)
		}
		if err != nil {
			return err
		}
		w := fo.Retain(ctx)
		waitFor(t, "the heavy task to run", func() bool { return heavy.current() == 1 })
		if occ := occupancyOf(c, pool); occ != 5 {
			t.Errorf("pool occupancy = %d, want the heavy task's full weight 5", occ)
		}
		if light.current() != 0 {
			t.Error("the light task started next to a task heavier than the limit")
		}
		stats = c.Stats()
		close(releaseHeavy)
		waitFor(t, "the light task to run once the pool is empty", func() bool { return light.current() == 1 })
		close(releaseLight)
		<-w.Finished()
		return groupErr(w)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	if e := statOf(t, stats, pool); e.Occupied.Last != 5 || e.Limit != 2 {
		t.Fatalf("pool: Occupied.Last=%d Limit=%d, want 5 and 2 — weight units", e.Occupied.Last, e.Limit)
	}
}

// TestWeightedPoolKeepsItemOrderAtTheHead: the head of a pool's queue waits until its weight fits, and lighter work
// behind it — a younger item's included — waits with it: a free slot never goes to a younger item's work while an
// older item has work queued.
func TestWeightedPoolKeepsItemOrderAtTheHead(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo")).SetLimit(2).SetBackpressure(BackpressureBuffered)
	pool := fo.AddPool(WithName("pool")).SetLimit(3)
	commit := c.AddStage(WithName("commit"))

	releaseA, releaseH, releaseL := make(chan struct{}), make(chan struct{}), make(chan struct{})
	starts := &recorder{}
	hold := func(name string, release <-chan struct{}) TaskFunc {
		return func(ctx context.Context) error {
			starts.add(name)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}
	}
	scheduled := make(chan struct{}) // item 2's work is queued
	go func() {
		<-scheduled
		waitFor(t, "A to run", func() bool { return len(starts.all()) >= 1 })
		// A (weight 1) runs; H (weight 3) does not fit next to it, and L (weight 1) must not pass H although it would.
		if occ, queued := occupancyOf(c, pool), queuedOf(c, pool); occ != 1 || queued != 2 {
			t.Errorf("pool occupancy=%d queued=%d while A runs, want 1 and 2: H and L must both wait", occ, queued)
		}
		if got := starts.all(); !slices.Equal(got, []string{"A"}) {
			t.Errorf("tasks started while A runs: %v, want [A]", got)
		}
		close(releaseA)
		waitFor(t, "H to run alone", func() bool { return occupancyOf(c, pool) == 3 && len(starts.all()) == 2 })
		if got := starts.all(); !slices.Equal(got, []string{"A", "H"}) {
			t.Errorf("tasks started once A is done: %v, want [A H]", got)
		}
		close(releaseH)
		waitFor(t, "L to run", func() bool { return len(starts.all()) == 3 })
		close(releaseL)
	}()
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		var tasks []Task
		if no == 1 {
			tasks = []Task{pool.NewTask(hold("A", releaseA)), pool.NewTask(hold("H", releaseH), WithWeight(3))}
		} else {
			tasks = []Task{pool.NewTask(hold("L", releaseL))}
		}
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx, tasks...)
		}
		if err != nil {
			return err
		}
		if no == 2 {
			close(scheduled)
		}
		return commit.MoveTo(ctx)
	})
	if got := starts.all(); !slices.Equal(got, []string{"A", "H", "L"}) {
		t.Fatalf("start order %v, want [A H L]", got)
	}
}

// TestWeightFreedByHeavyTaskStartsSeveralLightOnes: when a heavy task ends, the room it gives back is filled with as
// many queued light tasks as fit — not just the one its worker takes for itself.
func TestWeightFreedByHeavyTaskStartsSeveralLightOnes(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool")).SetLimit(4)

	releaseHeavy, releaseLight := make(chan struct{}), make(chan struct{})
	heavy, light := &gauge{}, &gauge{}
	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx,
				pool.NewTask(holdUntil(heavy, releaseHeavy), WithWeight(4)),
				pool.NewTasks(4, func(tctx context.Context, _ int) error { return holdUntil(light, releaseLight)(tctx) }),
			)
		}
		if err != nil {
			return err
		}
		w := fo.Retain(ctx)
		waitFor(t, "the heavy task to run", func() bool { return heavy.current() == 1 })
		if light.current() != 0 {
			t.Error("a light task started next to a task that fills the pool")
		}
		close(releaseHeavy)
		// The hand-out is one lock hold: by the time any light task runs, all four have been admitted or never will be.
		waitFor(t, "a light task to run", func() bool { return light.current() >= 1 })
		if occ := occupancyOf(c, pool); occ != 4 {
			t.Errorf("pool occupancy after the heavy task = %d, want 4: every light task that fits must start", occ)
		}
		waitFor(t, "all four light tasks to run at once", func() bool { return light.current() == 4 })
		close(releaseLight)
		<-w.Finished()
		return groupErr(w)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	if peak, entries := light.snapshot(); peak != 4 || entries != 4 {
		t.Fatalf("light tasks peak=%d entries=%d, want 4 and 4", peak, entries)
	}
}

// TestWeightedTaskKeepsRealWeightAcrossSetLimit: occupancy stores a task's real weight, not min(weight, limit), so
// raising the limit while a task heavier than the old limit runs cannot overbook the pool.
func TestWeightedTaskKeepsRealWeightAcrossSetLimit(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool")).SetLimit(2)

	releaseHeavy, releaseLight := make(chan struct{}), make(chan struct{})
	heavy, light := &gauge{}, &gauge{}
	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx,
				pool.NewTask(holdUntil(heavy, releaseHeavy), WithWeight(5)),
				pool.NewTask(holdUntil(light, releaseLight)),
			)
		}
		if err != nil {
			return err
		}
		w := fo.Retain(ctx)
		waitFor(t, "the heavy task to run", func() bool { return heavy.current() == 1 })
		pool.SetLimit(5) // 5 + 1 > 5: the light task still does not fit; a raise pumps before it returns
		if occ := occupancyOf(c, pool); occ != 5 {
			t.Errorf("pool occupancy after SetLimit(5) = %d, want 5: the light task must not start", occ)
		}
		pool.SetLimit(6) // now it fits
		waitFor(t, "the light task to run after the raise to 6", func() bool { return light.current() == 1 })
		close(releaseHeavy)
		close(releaseLight)
		<-w.Finished()
		return groupErr(w)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestWeightedMoveToSharesTheStageLimit: a stage's limit is a weight budget too: items of weight 2 run two at a time
// in a stage of limit 4, and the third waits at the door.
func TestWeightedMoveToSharesTheStageLimit(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(4)

	release := make(chan struct{})
	g := &gauge{}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	go func() {
		waitFor(t, "two items to be inside the stage", func() bool { return g.current() >= 2 })
		if occ := occupancyOf(c, s); occ != 4 {
			t.Errorf("stage occupancy = %d, want 4: two items of weight 2", occ)
		}
		if cur := g.current(); cur != 2 {
			t.Errorf("%d items of weight 2 inside a stage of limit 4, want 2", cur)
		}
		waitFor(t, "the third item to wait at the door", func() bool { return parkedOf(c) == 1 })
		close(release)
		cancel()
	}()
	_ = c.Run(ctx, func(ic context.Context) error {
		if err := s.MoveTo(ic, WithWeight(2)); err != nil {
			return err
		}
		return g.hold(func() error {
			select {
			case <-release:
			case <-ic.Done():
			}
			return nil
		})
	})
	if peak, entries := g.snapshot(); peak != 2 || entries < 3 {
		t.Fatalf("stage peak=%d entries=%d, want peak 2 and at least 3 items through", peak, entries)
	}
}

// TestWeightHeavierThanStageLimitIsAdmittedAlone: an item heavier than the stage's limit enters an empty stage and
// keeps the next item out until it leaves; Stats and DebugUnitOccupants report the real weight.
func TestWeightHeavierThanStageLimitIsAdmittedAlone(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(2)

	release := make(chan struct{})
	sampled := make(chan struct{})
	var stats Stats
	var occupants []UnitOccupants
	go func() {
		defer close(sampled)
		waitFor(t, "item 1 to be inside s", func() bool { return occupancyOf(c, s) >= 1 })
		if occ := occupancyOf(c, s); occ != 5 {
			t.Errorf("s occupancy = %d, want the item's full weight 5", occ)
		}
		waitFor(t, "item 2 to wait at the door of s", func() bool { return parkedOf(c) == 1 })
		stats = c.Stats()
		occupants = c.DebugUnitOccupants()
		close(release)
	}()
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			if err := s.MoveTo(ctx, WithWeight(5)); err != nil {
				return err
			}
			<-release
			return nil
		}
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		if occ := occupancyOf(c, s); occ != 1 {
			t.Errorf("item 2 entered s at occupancy %d, want 1: item 1's whole weight is gone", occ)
		}
		return nil
	})
	<-sampled

	if e := statOf(t, stats, s); e.Occupied.Last != 5 || e.Limit != 2 {
		t.Fatalf("s: Occupied.Last=%d Limit=%d, want 5 and 2 — weight units", e.Occupied.Last, e.Limit)
	}
	for _, o := range occupants {
		if o.Unit == Unit(s) {
			if want := []Occupant{{Item: 1, Weight: 5}}; !slices.Equal(o.InBody, want) {
				t.Fatalf("s InBody = %v, want %v: one record with the item's weight", o.InBody, want)
			}
		}
	}
}

// TestWeightMaxIntPoolTaskRunsAlone: the room check must not overflow. A task of weight math.MaxInt runs alone, and
// the weight-1 task queued behind it waits until it ends — the occupancy never wraps.
func TestWeightMaxIntPoolTaskRunsAlone(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool")).SetLimit(2)

	releaseHeavy, releaseLight := make(chan struct{}), make(chan struct{})
	heavy, light := &gauge{}, &gauge{}
	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx,
				pool.NewTask(holdUntil(heavy, releaseHeavy), WithWeight(math.MaxInt)),
				pool.NewTask(holdUntil(light, releaseLight)),
			)
		}
		if err != nil {
			return err
		}
		w := fo.Retain(ctx)
		waitFor(t, "the heavy task to run", func() bool { return heavy.current() == 1 })
		if occ := occupancyOf(c, pool); occ != math.MaxInt {
			t.Errorf("pool occupancy = %d, want math.MaxInt: the light task must not be admitted on top", occ)
		}
		if light.current() != 0 {
			t.Error("the light task started next to a task of weight math.MaxInt")
		}
		close(releaseHeavy)
		waitFor(t, "the light task to run once the pool is empty", func() bool { return light.current() == 1 })
		if occ := occupancyOf(c, pool); occ != 1 {
			t.Errorf("pool occupancy with the light task = %d, want 1", occ)
		}
		close(releaseLight)
		<-w.Finished()
		return groupErr(w)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestWeightMaxIntStageItemRunsAlone: the same for a stage: an item of weight math.MaxInt keeps the next item out.
func TestWeightMaxIntStageItemRunsAlone(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(2)

	release := make(chan struct{})
	entered := make(chan struct{}) // item 2 is inside s
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		// Either item 2 waits at the door, or the room check wrapped and let it in (item 2 reports that itself).
		waitFor(t, "item 2 to wait at the door of s", func() bool {
			select {
			case <-entered:
				return true
			default:
				return parkedOf(c) == 1
			}
		})
		if occ := occupancyOf(c, s); occ != math.MaxInt {
			t.Errorf("s occupancy = %d, want math.MaxInt while item 1 is inside", occ)
		}
		close(release)
	}()
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			if err := s.MoveTo(ctx, WithWeight(math.MaxInt)); err != nil {
				return err
			}
			<-release
			return nil
		}
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		close(entered)
		if occ := occupancyOf(c, s); occ != 1 {
			t.Errorf("item 2 entered s at occupancy %d, want 1: item 1 must have left first", occ)
		}
		return nil
	})
	<-sampled
}

// TestTryMoveToWithWeightDeclinesWhenItDoesNotFit: a non-waiting entry with a weight enters only if that weight fits
// right now. Declined, nothing changes, and the same item may try again lighter.
func TestTryMoveToWithWeightDeclinesWhenItDoesNotFit(t *testing.T) {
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
		// Item 1 holds 2 of 3: weight 2 does not fit, weight 1 does.
		ok, err := s.TryMoveTo(ctx, WithWeight(2))
		if err != nil {
			return err
		}
		if ok {
			t.Error("weight 2 entered next to a weight of 2 in a stage of limit 3")
			close(tried)
			return nil // the stage is spent: the lighter try below would be a re-entry
		}
		if occ := occupancyOf(c, s); occ != 2 {
			t.Errorf("s occupancy after the declined try = %d, want 2 (unchanged)", occ)
		}
		if occ := occupancyOf(c, c.StartingStage()); occ != 1 {
			t.Errorf("start occupancy = %d, want 1 — the declined item stays in the previous node", occ)
		}
		ok, err = s.TryMoveTo(ctx, WithWeight(1))
		if err != nil {
			return err
		}
		if !ok {
			t.Error("weight 1 was declined although it fits in what is left")
		}
		if occ := occupancyOf(c, s); occ != 3 {
			t.Errorf("s occupancy after the lighter try = %d, want 3", occ)
		}
		close(tried)
		return nil
	})
}

// TestWeightedWaitingRoomCountsItems: the waiting room counts items, not weight: an item of weight 2 waiting in front
// of a full stage takes one queued slot of a room of size 1. A move that fails while it waits there leaves it in the
// room, and the retry's weight is the one that counts: a lighter retry enters as soon as it fits.
func TestWeightedWaitingRoomCountsItems(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s")).SetLimit(3).SetQueueSize(1)

	release := make(chan struct{})
	retrying := make(chan struct{})
	go func() {
		<-retrying
		close(release) // let item 1 out only once item 2 is in
	}()
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			if err := s.MoveTo(ctx, WithWeight(2)); err != nil {
				return err
			}
			<-release
			return nil
		}
		dctx, dcancel := context.WithCancel(ctx)
		defer dcancel()
		go func() {
			waitFor(t, "item 2 to wait in front of s", func() bool { return queueOccupancy(c, s) == 1 })
			if occ := occupancyOf(c, s); occ != 2 {
				t.Errorf("s occupancy while item 2 waits in its room = %d, want 2: 2 + 2 does not fit in 3", occ)
			}
			dcancel()
		}()
		if err := s.MoveTo(dctx, WithWeight(2)); !errors.Is(err, context.Canceled) {
			t.Errorf("MoveTo with the canceled call context = %v, want Canceled", err)
		}
		if got := queueOccupancy(c, s); got != 1 {
			t.Errorf("s waiting room holds %d after the failed move, want 1 (the item stays there)", got)
		}
		// Weight 1 fits next to item 1's 2: the retry enters from the room without waiting for item 1.
		if err := s.MoveTo(ctx, WithWeight(1)); err != nil {
			return err
		}
		if occ := occupancyOf(c, s); occ != 3 {
			t.Errorf("s occupancy after the retry = %d, want 3: the admitted call's weight counts", occ)
		}
		if got := queueOccupancy(c, s); got != 0 {
			t.Errorf("s waiting room holds %d after the item entered, want 0", got)
		}
		close(retrying)
		return nil
	})
}

// TestRetainKeepsTheFullWeight: Retain and RetainFor keep all of the item's weight in the stage after it moves on,
// and give all of it back at once.
func TestRetainKeepsTheFullWeight(t *testing.T) {
	c := New()
	a := c.AddStage(WithName("a")).SetLimit(4)
	b := c.AddStage(WithName("b")).SetLimit(4)
	d := c.AddStage(WithName("d"))

	bg := make(chan struct{})
	err := runOnce(t, c, func(ctx context.Context) error {
		if err := a.MoveTo(ctx, WithWeight(3)); err != nil {
			return err
		}
		release := a.Retain(ctx)
		if err := b.MoveTo(ctx, WithWeight(2)); err != nil {
			return err
		}
		if occ := occupancyOf(c, a); occ != 3 {
			t.Errorf("a occupancy after moving on with a Retain = %d, want the full weight 3", occ)
		}
		release()
		if occ := occupancyOf(c, a); occ != 0 {
			t.Errorf("a occupancy after release = %d, want 0", occ)
		}
		w := b.RetainFor(ctx, func(context.Context) error {
			<-bg
			return nil
		})
		if err := d.MoveTo(ctx); err != nil {
			return err
		}
		if occ := occupancyOf(c, b); occ != 2 {
			t.Errorf("b occupancy after moving on with a RetainFor = %d, want the full weight 2", occ)
		}
		close(bg)
		<-w.Finished()
		if occ := occupancyOf(c, b); occ != 0 {
			t.Errorf("b occupancy after the RetainFor task returned = %d, want 0", occ)
		}
		return w.Wait(ctx)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
}

// TestWeightedMoveToFanOut: an item's weight counts against the fan-out's limit as it does against a stage's: a
// second item's non-waiting entry is declined while its weight does not fit, and enters with one that does.
func TestWeightedMoveToFanOut(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo")).SetLimit(3)
	fo.AddPool(WithName("pool"))
	commit := c.AddStage(WithName("commit"))

	inside := make(chan struct{}) // item 1 is inside with the door open
	tried := make(chan struct{})
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			err := fo.MoveTo(ctx, WithWeight(2))
			if err == nil {
				err = fo.Schedule(ctx) // a known-empty batch opens the door for item 2
			}
			if err != nil {
				return err
			}
			if occ := occupancyOf(c, fo); occ != 2 {
				t.Errorf("fo occupancy = %d, want the item's weight 2", occ)
			}
			close(inside)
			<-tried
			return commit.MoveTo(ctx)
		}
		<-inside
		ok, err := fo.TryMoveTo(ctx, WithWeight(2))
		if err != nil {
			return err
		}
		if ok {
			t.Error("weight 2 entered next to a weight of 2 in a fan-out of limit 3")
			close(tried)
			return commit.MoveTo(ctx) // the fan-out is spent: the lighter try below would be a re-entry
		}
		if occ := occupancyOf(c, fo); occ != 2 {
			t.Errorf("fo occupancy after the declined try = %d, want 2 (unchanged)", occ)
		}
		ok, err = fo.TryMoveTo(ctx, WithWeight(1))
		if err != nil {
			return err
		}
		if !ok {
			t.Error("weight 1 was declined although it fits in what is left")
		}
		if occ := occupancyOf(c, fo); occ != 3 {
			t.Errorf("fo occupancy after the lighter try = %d, want 3", occ)
		}
		close(tried)
		return commit.MoveTo(ctx)
	})
}

// TestWeightedLaneTask: a weighted lane task runs like any other. Its weight is stored at the lane's entrance — Stats
// shows it against the entrance's limit of 1 — and does not carry into the child's own moves.
func TestWeightedLaneTask(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	lane := fo.AddLane(WithName("lane"))
	in := lane.AddStage(WithName("in")).SetLimit(2)

	releaseEntrance, releaseIn := make(chan struct{}), make(chan struct{})
	entrance, inside := &gauge{}, &gauge{}
	var stats Stats
	err := runOnce(t, c, func(ctx context.Context) error {
		err := fo.MoveTo(ctx)
		if err == nil {
			err = fo.Schedule(ctx, lane.NewTasks(2, func(cctx context.Context, _ int) error {
				if err := holdUntil(entrance, releaseEntrance)(cctx); err != nil {
					return err
				}
				if err := in.MoveTo(cctx); err != nil { // weight 1: the task's weight stays at the entrance
					return err
				}
				return holdUntil(inside, releaseIn)(cctx)
			}, WithWeight(5)))
		}
		if err != nil {
			return err
		}
		w := fo.Retain(ctx)
		waitFor(t, "the first child to run in the entrance", func() bool { return entrance.current() == 1 })
		stats = c.Stats()
		close(releaseEntrance)
		// With limit 2, both children fit in `in` only if the lane task's weight did not follow them there.
		waitFor(t, "both children to be inside in", func() bool { return inside.current() == 2 })
		if occ := occupancyOf(c, in); occ != 2 {
			t.Errorf("in occupancy = %d, want 2: a child weighs 1 in the lane's stages", occ)
		}
		close(releaseIn)
		<-w.Finished()
		return groupErr(w)
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	if e := statOf(t, stats, lane); e.Occupied.Last != 5 || e.Limit != 1 {
		t.Fatalf("lane: Occupied.Last=%d Limit=%d, want 5 and 1 — the stored weight over the entrance's limit",
			e.Occupied.Last, e.Limit)
	}
	if peak, entries := inside.snapshot(); peak != 2 || entries != 2 {
		t.Fatalf("in: peak=%d entries=%d, want 2 and 2", peak, entries)
	}
}
