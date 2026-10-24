package conveyor

// UnitOccupants is a point-in-time snapshot of exactly which items occupy one unit right now. See
// Conveyor.DebugUnitOccupants.
type UnitOccupants struct {
	Unit Unit

	// InBody lists the items holding weight in the node itself, in arrival order: one record per item, with the
	// weight it holds there (an item running three tasks of weight 1 on a pool shows once, with Weight 3). A record
	// may belong to an item that has already moved on: weight kept by Retain, RetainFor or FanOut.Retain, or the
	// previous node's weight kept under Balanced or Strict backpressure until the item's initial batch makes progress
	// (see FanOutBackpressure). Such an item appears in two units at once.
	InBody []Occupant

	// InQueue lists the item numbers waiting in front of the node, in arrival order. Under Balanced or Strict an entry
	// may belong to an item already admitted to the fan-out from its waiting room. For a branch it is the backlog in
	// queue order (item age, then Schedule order), one entry per submission whose tasks are not all handed out yet: a
	// Schedule call after entry, or all calls before entry together.
	InQueue []int64
}

// Occupant is one item holding weight in a node (see UnitOccupants.InBody).
type Occupant struct {
	Item   int64 // the item number (see ItemNoFromContext)
	Weight int   // how much of the node's limit the item holds there
}

// DebugUnitOccupants reports who occupies every unit right now (see the Conveyor interface).
func (c *conveyor) DebugUnitOccupants() []UnitOccupants {
	r := c.currentRun.Load()
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	n := len(c.units)
	inBody := make([][]Occupant, n)
	inQueue := make([][]int64, n)
	for _, scope := range r.scopes {
		for it := scope.head; it != nil; it = it.next {
			for unitIdx, weight := range it.occupied {
				if weight > 0 { // one record per item, whatever its weight — a byte budget would mean millions of slots
					inBody[unitIdx] = append(inBody[unitIdx], Occupant{Item: it.no, Weight: weight})
				}
			}
			if it.queuedAt >= 0 {
				inQueue[it.queuedAt] = append(inQueue[it.queuedAt], it.no)
			}
			for _, h := range it.holds { // a queued token kept by an item already admitted from that waiting room
				if h.queued {
					inQueue[h.queuedUnit] = append(inQueue[h.queuedUnit], it.no)
				}
			}
		}
	}

	result := make([]UnitOccupants, n)
	for _, u := range c.units {
		q := inQueue[u.index]
		if u.kind == kindStart && u.branchSeries != nil {
			// A branch's backlog is not the queuedAt admission gate (a branch has no waiting room of its own — its
			// work is born already queued): it is the collections not yet handed out, one per scheduled batch.
			q = nil
			for _, col := range r.taskQueues[u.index] {
				q = append(q, col.it.no)
			}
		}
		result[u.index] = UnitOccupants{Unit: u.handle(), InBody: inBody[u.index], InQueue: q}
	}
	return result
}
