package conveyor

import (
	"fmt"
	"sync"
)

// DynamicWeight is an item's weight for entering one node that may change until the item is in: a MoveOption like
// WithWeight, with Set. A waiting MoveTo follows the changes: the item enters when its current weight fits, or when
// the node is empty. The node takes the weight the item has at that moment; later Set calls change nothing, and
// Weight returns what the node took.
//
// Use it when the item still grows while it waits to enter, e.g. a batch that takes more messages until the next
// stage has room:
//
//	w := conveyor.NewDynamicWeight(len(batch))
//	more := c.StartingStage().RetainFor(ctx, func(context.Context) error {
//		return readMore(readCtx, &batch, w) // calls w.Set(len(batch)) after each message
//	})
//	if err := fetch.MoveTo(ctx, w); err != nil {
//		return err
//	}
//
// A DynamicWeight serves one entry. It may be passed again after a TryMoveTo that did not enter or a MoveTo that
// failed. Passing it to a move panics once an item has entered with it, and while another move waits with it.
//
// Set and Weight are safe for concurrent use.
type DynamicWeight struct {
	// mu guards the fields below. It is taken under run.mu by a move; Set never holds it while it takes run.mu.
	mu sync.Mutex
	w  int
	// waiter is the run of the move in progress with this weight, woken when Set lowers it; nil otherwise.
	waiter *run
	// entered says an item has entered a node with this weight: w is what the node took, and Set is a no-op.
	entered bool
}

// NewDynamicWeight creates a DynamicWeight with the weight w. A w below 1 panics.
func NewDynamicWeight(w int) *DynamicWeight {
	if w < 1 {
		panic(fmt.Errorf("NewDynamicWeight(%d): %w: want >= 1", w, errInvalidValue))
	}
	return &DynamicWeight{w: w}
}

// Set changes the weight to w. It does nothing once the item has entered the node. A w below 1 panics.
func (d *DynamicWeight) Set(w int) {
	if w < 1 {
		panic(fmt.Errorf("DynamicWeight.Set(%d): %w: want >= 1", w, errInvalidValue))
	}
	d.mu.Lock()
	if d.entered {
		d.mu.Unlock()
		return
	}
	lowered := w < d.w
	d.w = w
	r := d.waiter
	d.mu.Unlock()
	// Only a lower weight can make a waiting move admissible. The move read the old weight under r.mu, which it
	// holds until it parks, so this broadcast cannot come too early.
	if lowered && r != nil {
		r.mu.Lock()
		r.cond.Broadcast()
		r.unlock()
	}
}

// Weight returns the current weight: the last Set, or what the node took once the item has entered it.
func (d *DynamicWeight) Weight() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.w
}

func (d *DynamicWeight) applyToMoveCfg(c *moveConfig) {
	if d == nil {
		panic(fmt.Errorf("nil DynamicWeight: %w", errInvalidValue))
	}
	c.dyn = d
}

// attach binds the weight to a move of run r for the duration of the call, so Set can wake it. It panics if the
// weight has served its entry or another move holds it. Caller holds r.mu.
func (d *DynamicWeight) attach(r *run) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch {
	case d.entered:
		panic(fmt.Errorf("an item has already entered a node with this DynamicWeight: %w", errWeightReused))
	case d.waiter != nil:
		panic(fmt.Errorf("another move is in progress with this DynamicWeight: %w", errWeightReused))
	}
	d.waiter = r
}

// detach ends the binding of attach: the move has returned.
func (d *DynamicWeight) detach() {
	d.mu.Lock()
	d.waiter = nil
	d.mu.Unlock()
}

// fix records that the item entered with weight w: the weight is final from here on. w is the weight the admission
// check saw, so a Set that came after the check is undone here, as one after the entry. Caller holds run.mu.
func (d *DynamicWeight) fix(w int) {
	d.mu.Lock()
	d.w, d.entered = w, true
	d.mu.Unlock()
}
