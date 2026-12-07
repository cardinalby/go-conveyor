package topology

import (
	"fmt"

	conveyor "github.com/cardinalby/go-conveyor"
)

// Built is a Spec's interpretation: a ready-to-run Conveyor plus the id -> Unit lookup that the live control
// methods (SetLimit, SetQueueSize) and the ItemProcessor built for the same Spec key off. Handles[StartID] is
// always present. Depth records, for every id, how many branch crossings separate it from the root series (0 for a
// top-level node, 1 for a branch or a node inside it, 2 one lane deeper, and so on) — Manager.State's WorkerCount
// needs it to know which occupants live outside the root scope (see its own doc).
type Built struct {
	Conveyor conveyor.Conveyor
	Handles  map[string]conveyor.Unit
	Depth    map[string]int
}

// nodeHost is what buildNodes needs to add nodes to a series: the conveyor itself (the root series) or a Lane (a
// branch's own interior series) — both expose the identical AddStage/AddFanOut shape, so one recursive function
// builds either.
type nodeHost interface {
	AddStage(opts ...conveyor.NodeOption) conveyor.Stage
	AddFanOut(opts ...conveyor.NodeOption) conveyor.FanOut
}

// Build interprets spec into a fresh Conveyor: one AddStage/AddFanOut/AddPool/AddLane call per node/branch,
// recursing into a lane's own interior nodes exactly like the top level, with WithStartingStageName, WithName,
// SetLimit and SetQueueSize applied from the spec, plus whatever options the caller passes through — see runtime.Manager.Run, which supplies
// WithDrainContext so its own force-stop button can cancel in-flight items on demand instead of leaving them to
// finish on their own.
//
// It returns an error for a malformed spec (a blank, reserved or duplicate id, an unknown Kind, a limit or queue size
// out of range) rather than letting the conveyor package panic on a handle mix-up later, in ItemProcessor, or on an
// out-of-range value in its setters.
func Build(spec Spec, options ...conveyor.Option) (*Built, error) {
	if spec.ItemsLimit < 0 {
		return nil, fmt.Errorf("itemsLimit %d: want >= 0", spec.ItemsLimit)
	}
	options = append([]conveyor.Option{conveyor.WithStartingStageName(spec.StartName)}, options...)
	c := conveyor.New(options...).SetItemLimit(spec.ItemsLimit)
	built := &Built{
		Conveyor: c,
		Handles:  map[string]conveyor.Unit{StartID: c.StartingStage()},
		Depth:    map[string]int{StartID: 0},
	}

	claim := func(id string) error {
		switch {
		case id == "":
			return fmt.Errorf("node has a blank id")
		case id == StartID:
			return fmt.Errorf("node id %q is reserved", id)
		}
		if _, exists := built.Handles[id]; exists {
			return fmt.Errorf("duplicate node id %q", id)
		}
		return nil
	}

	if err := buildNodes(spec.Nodes, c, 0, built, claim); err != nil {
		return nil, err
	}
	return built, nil
}

// CheckCapacity reports a limit or queue size the conveyor's setters would panic on: a limit below 1, a negative
// queue size.
func CheckCapacity(limit, queueSize int) error {
	switch {
	case limit < 1:
		return fmt.Errorf("limit %d: want >= 1", limit)
	case queueSize < 0:
		return fmt.Errorf("queue size %d: want >= 0", queueSize)
	}
	return nil
}

// BackpressureMode maps a Spec's Backpressure to the library's mode. An empty value is BackpressureBalanced (the
// library's default); anything else unknown is an error, like an unknown Kind.
func BackpressureMode(b Backpressure) (conveyor.FanOutBackpressure, error) {
	switch b {
	case "", BackpressureBalanced:
		return conveyor.BackpressureBalanced, nil
	case BackpressureBuffered:
		return conveyor.BackpressureBuffered, nil
	case BackpressureStrict:
		return conveyor.BackpressureStrict, nil
	default:
		return conveyor.BackpressureBalanced, fmt.Errorf("unknown backpressure %q", b)
	}
}

// BackpressureName is the inverse of BackpressureMode, for reporting a live fan-out's mode in a State snapshot.
func BackpressureName(m conveyor.FanOutBackpressure) Backpressure {
	switch m {
	case conveyor.BackpressureBuffered:
		return BackpressureBuffered
	case conveyor.BackpressureStrict:
		return BackpressureStrict
	default:
		return BackpressureBalanced
	}
}

// buildNodes builds nodes onto host (the conveyor root, or one lane's interior series) at the given depth, filling
// built.Handles/Depth as it goes and recursing into every lane branch's own Nodes one depth deeper.
func buildNodes(nodes []NodeSpec, host nodeHost, depth int, built *Built, claim func(string) error) error {
	for _, n := range nodes {
		if err := claim(n.ID); err != nil {
			return err
		}
		if err := CheckCapacity(n.Limit, n.QueueSize); err != nil {
			return fmt.Errorf("node %q: %w", n.ID, err)
		}
		switch n.Kind {
		case KindStage:
			built.Handles[n.ID] = host.AddStage(conveyor.WithName(n.Name)).SetLimit(n.Limit).SetQueueSize(n.QueueSize)
			built.Depth[n.ID] = depth
		case KindFanOut:
			mode, err := BackpressureMode(n.Backpressure)
			if err != nil {
				return fmt.Errorf("node %q: %w", n.ID, err)
			}
			f := host.AddFanOut(conveyor.WithName(n.Name)).SetLimit(n.Limit).SetQueueSize(n.QueueSize).SetBackpressure(mode)
			built.Handles[n.ID] = f
			built.Depth[n.ID] = depth
			for _, br := range n.Branches {
				if err := claim(br.ID); err != nil {
					return err
				}
				switch br.Kind {
				case KindPool:
					if err := CheckCapacity(br.Limit, 0); err != nil {
						return fmt.Errorf("branch %q: %w", br.ID, err)
					}
					built.Handles[br.ID] = f.AddPool(conveyor.WithName(br.Name)).SetLimit(br.Limit)
					built.Depth[br.ID] = depth + 1
				case KindLane:
					lane := f.AddLane(conveyor.WithName(br.Name))
					built.Handles[br.ID] = lane
					built.Depth[br.ID] = depth + 1
					if err := buildNodes(br.Nodes, lane, depth+1, built, claim); err != nil {
						return err
					}
				default:
					return fmt.Errorf("branch %q: unknown kind %q", br.ID, br.Kind)
				}
			}
		default:
			return fmt.Errorf("node %q: unknown kind %q", n.ID, n.Kind)
		}
	}
	return nil
}
