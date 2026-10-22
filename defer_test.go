package conveyor

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestDeferRunsAfterAllWork: the Defer functions run once the processor has returned and all work it started has
// finished — here a RetainFor task and a retained fan-out body still running at the return — last registered first.
func TestDeferRunsAfterAllWork(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s"))
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool"))
	commit := c.AddStage(WithName("commit"))

	rec := &recorder{}
	var outcomes []error // written by the Defer functions on the item's worker; read after Run has joined it
	err := runOnce(t, c, func(ctx context.Context) error {
		returned := make(chan struct{})
		defer close(returned)
		c.Defer(ctx, func(err error) {
			rec.add("defer-1")
			outcomes = append(outcomes, err)
		})
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		s.RetainFor(ctx, func(context.Context) error {
			<-returned
			rec.add("retain-done")
			return nil
		})
		if err := fo.Schedule(ctx, pool.NewTask(func(context.Context) error {
			<-returned
			rec.add("task-done")
			return nil
		})); err != nil {
			return err
		}
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		fo.Retain(ctx)
		if err := commit.MoveTo(ctx); err != nil {
			return err
		}
		c.Defer(ctx, func(err error) {
			rec.add("defer-2")
			outcomes = append(outcomes, err)
		})
		rec.add("returned")
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	events := rec.all()
	if len(events) != 5 || events[0] != "returned" || !slices.Equal(events[3:], []string{"defer-2", "defer-1"}) ||
		!slices.Contains(events[1:3], "retain-done") || !slices.Contains(events[1:3], "task-done") {
		t.Fatalf("events = %v, want returned, retain-done and task-done in any order, defer-2, defer-1", events)
	}
	if !slices.Equal(outcomes, []error{nil, nil}) {
		t.Fatalf("outcomes = %v, want nil for both", outcomes)
	}
}

// TestDeferGetsItemOutcome: fn receives the item's outcome — the processor's error, the error of work it never
// joined, or the ShutdownError of an abort. A canceled item still registers.
func TestDeferGetsItemOutcome(t *testing.T) {
	boom := errors.New("boom")

	t.Run("processor error", func(t *testing.T) {
		c := New()
		var got error
		err := runOnce(t, c, func(ctx context.Context) error {
			c.Defer(ctx, func(err error) { got = err })
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("run = %v, want %v", err, boom)
		}
		if !errors.Is(got, boom) {
			t.Fatalf("outcome = %v, want %v", got, boom)
		}
	})

	t.Run("unjoined task error", func(t *testing.T) {
		c := New()
		s := c.AddStage(WithName("s"))
		var got error
		_ = runOnce(t, c, func(ctx context.Context) error {
			c.Defer(ctx, func(err error) { got = err })
			if err := s.MoveTo(ctx); err != nil {
				return err
			}
			s.RetainFor(ctx, func(context.Context) error { return boom })
			return nil
		})
		var te TaskError
		if !errors.As(got, &te) || !errors.Is(got, boom) {
			t.Fatalf("outcome = %v, want a TaskError wrapping %v", got, boom)
		}
	})

	t.Run("aborted", func(t *testing.T) {
		c := New(WithDrainTimeout(0))
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		var got error
		// No MoveTo: the item keeps the start stage, so it is the only one.
		_ = c.Run(ctx, func(ctx context.Context) error {
			cancel()
			<-ctx.Done()
			c.Defer(ctx, func(err error) { got = err })
			return context.Cause(ctx)
		})
		var se ShutdownError
		if !errors.As(got, &se) {
			t.Fatalf("outcome = %v, want a ShutdownError", got)
		}
	})
}

// TestDeferFromTaskContexts: a pool task and a RetainFor task may register on the item with their own contexts. The
// functions run at the item's completion, not at the end of the task.
func TestDeferFromTaskContexts(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	pool := fo.AddPool(WithName("pool"))
	s := c.AddStage(WithName("s"))

	rec := &recorder{}
	err := runOnce(t, c, func(ctx context.Context) error {
		c.Defer(ctx, func(error) { rec.add("defer-proc") })
		if err := fo.Schedule(ctx, pool.NewTask(func(tctx context.Context) error {
			c.Defer(tctx, func(error) { rec.add("defer-task") })
			return nil
		})); err != nil {
			return err
		}
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		if err := s.MoveTo(ctx); err != nil { // joins the body: the task has registered by now
			return err
		}
		g := s.RetainFor(ctx, func(rctx context.Context) error {
			c.Defer(rctx, func(error) { rec.add("defer-retain") })
			return nil
		})
		if err := g.Wait(ctx); err != nil {
			return err
		}
		rec.add("returned")
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	want := []string{"returned", "defer-retain", "defer-task", "defer-proc"}
	if events := rec.all(); !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

// TestDeferRunsAfterSlotsAreFreed: item 1's Defer function waits for item 2 to enter s, the stage item 1 was in last.
// That is only possible because the item leaves all nodes before its Defer functions run.
func TestDeferRunsAfterSlotsAreFreed(t *testing.T) {
	c := New()
	s := c.AddStage(WithName("s"))

	in2 := make(chan struct{})
	var entered atomic.Bool
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		if no == 1 {
			c.Defer(ctx, func(error) {
				select {
				case <-in2:
					entered.Store(true)
				case <-time.After(testTimeout / 4):
				}
			})
		}
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		if no == 2 {
			close(in2)
		}
		return nil
	})
	if !entered.Load() {
		t.Fatalf("item 2 could not enter s while item 1's Defer function ran")
	}
}

// TestDeferCountsAgainstItemLimit: an item counts as in flight until its Defer functions return, so with
// SetItemLimit(1) the next item starts only after them.
func TestDeferCountsAgainstItemLimit(t *testing.T) {
	c := New().SetItemLimit(1)
	rec := &recorder{}
	var inFlight atomic.Int64
	runNOK(t, c, 2, func(ctx context.Context, no int64) error {
		rec.add("start-%d", no)
		c.Defer(ctx, func(error) {
			inFlight.Store(int64(c.Stats().InFlight.Last))
			rec.add("defer-%d", no)
		})
		return nil
	})
	want := []string{"start-1", "defer-1", "start-2", "defer-2"}
	if events := rec.all(); !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if got := inFlight.Load(); got != 1 {
		t.Fatalf("InFlight in a Defer function = %d, want 1 (the item itself)", got)
	}
}

// TestDeferFromLaneChild: a lane child and a task at the lane's interior fan-out register on the root item with their
// own contexts. The functions run once the root item has completed, not when the child does.
func TestDeferFromLaneChild(t *testing.T) {
	c := New()
	fo := c.AddFanOut(WithName("fo"))
	lane := fo.AddLane(WithName("lane"))
	inner := lane.AddFanOut(WithName("inner"))
	ipool := inner.AddPool(WithName("ipool"))

	rec := &recorder{}
	err := runOnce(t, c, func(ctx context.Context) error {
		if err := fo.Schedule(ctx, lane.NewTask(func(cctx context.Context) error {
			c.Defer(cctx, func(error) { rec.add("defer-child") })
			if err := inner.Schedule(cctx, ipool.NewTask(func(tctx context.Context) error {
				c.Defer(tctx, func(error) { rec.add("defer-task") })
				return nil
			})); err != nil {
				return err
			}
			return inner.MoveTo(cctx)
		})); err != nil {
			return err
		}
		if err := fo.MoveTo(ctx); err != nil {
			return err
		}
		if err := fo.Wait(ctx); err != nil {
			return err
		}
		rec.add("joined")
		return nil
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run failed: %v", err)
	}
	want := []string{"joined", "defer-task", "defer-child"}
	if events := rec.all(); !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

// TestRunDefersLikeGoDefer: the functions run last registered first, the rest still run if one panics, and mu is held
// again when the panic leaves runDefers.
func TestRunDefersLikeGoDefer(t *testing.T) {
	r := &run{}
	r.cond = sync.NewCond(&r.mu)
	var ran []int
	it := &item{defers: []func(error){
		func(error) { ran = append(ran, 1) },
		func(error) { panic("boom") },
		func(error) { ran = append(ran, 3) },
	}}
	r.mu.Lock()
	err := recoveredErr(func() { r.runDefers(it, nil) })
	if r.mu.TryLock() {
		t.Fatalf("mu is not held after runDefers panicked")
	}
	r.mu.Unlock()
	if err == nil || err.Error() != "boom" {
		t.Fatalf("panic = %v, want boom", err)
	}
	if !slices.Equal(ran, []int{3, 1}) {
		t.Fatalf("ran = %v, want [3 1]", ran)
	}
}

// TestRunWaitsForDefers: Run returns only after every Defer function has run, those registered by lane children
// included.
func TestRunWaitsForDefers(t *testing.T) {
	const items, children = 5, 3
	c := New()
	s := c.AddStage(WithName("s"))
	fo := c.AddFanOut(WithName("fo"))
	lane := fo.AddLane(WithName("lane"))

	var ran atomic.Int64
	cleanup := func(error) {
		spin()
		ran.Add(1)
	}
	runNOK(t, c, items, func(ctx context.Context, no int64) error {
		c.Defer(ctx, cleanup)
		if err := s.MoveTo(ctx); err != nil {
			return err
		}
		if err := fo.Schedule(ctx, lane.NewTasks(children, func(cctx context.Context, _ int) error {
			c.Defer(cctx, cleanup)
			return nil
		})); err != nil {
			return err
		}
		return fo.MoveTo(ctx) // returns inside the fan-out: completion joins the body
	})
	if got, want := ran.Load(), int64(items*(1+children)); got != want {
		t.Fatalf("%d Defer functions ran by the time Run returned, want %d", got, want)
	}
}

// TestDeferPanics: misuse panics at the call.
func TestDeferPanics(t *testing.T) {
	t.Run("nil fn", func(t *testing.T) {
		c := New()
		panicsInItem(t, c, errNilTaskFunc, func(ctx context.Context) { c.Defer(ctx, nil) })
	})
	t.Run("foreign context", func(t *testing.T) {
		assertPanics(t, ErrForeignContext, func() { New().Defer(context.Background(), func(error) {}) })
	})
	t.Run("another conveyor", func(t *testing.T) {
		c, other := New(), New()
		panicsInItem(t, c, errInvalidUnit, func(ctx context.Context) { other.Defer(ctx, func(error) {}) })
	})
	t.Run("completed item", func(t *testing.T) {
		c := New()
		var got error
		_ = runOnce(t, c, func(ctx context.Context) error {
			c.Defer(ctx, func(error) {
				got = recoveredErr(func() { c.Defer(ctx, func(error) {}) })
			})
			return nil
		})
		if !errors.Is(got, ErrStaleContext) {
			t.Fatalf("panic = %v, want %v", got, ErrStaleContext)
		}
	})
}
