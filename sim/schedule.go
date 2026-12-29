package sim

import (
	"fmt"
	"strings"
)

// FaultKind is one thing the world does to the cluster.
type FaultKind uint8

const (
	Propose FaultKind = iota
	Crash
	Recover
	Partition
	Heal
)

func (f FaultKind) String() string {
	switch f {
	case Propose:
		return "propose"
	case Crash:
		return "crash"
	case Recover:
		return "recover"
	case Partition:
		return "partition"
	case Heal:
		return "heal"
	}
	return "?"
}

// Fault is a single scheduled event, at a virtual time.
type Fault struct {
	At   int64
	Kind FaultKind
	Node int    // Crash, Recover
	Side []int  // Partition: the nodes on one side of the split
	Cmd  string // Propose
}

func (f Fault) String() string {
	switch f.Kind {
	case Propose:
		return fmt.Sprintf("t=%-6d propose %q", f.At, f.Cmd)
	case Crash:
		return fmt.Sprintf("t=%-6d crash node %d", f.At, f.Node)
	case Recover:
		return fmt.Sprintf("t=%-6d recover node %d", f.At, f.Node)
	case Partition:
		parts := make([]string, len(f.Side))
		for i, n := range f.Side {
			parts[i] = fmt.Sprint(n)
		}
		return fmt.Sprintf("t=%-6d partition {%s} from the rest", f.At, strings.Join(parts, ","))
	case Heal:
		return fmt.Sprintf("t=%-6d heal the partition", f.At)
	}
	return "?"
}

// Schedule is a complete, replayable description of a run. Everything that
// is not derivable from the seed lives here, so the shrinker has something
// concrete to remove entries from.
type Schedule struct {
	Seed   int64
	Nodes  int
	Until  int64
	Faults []Fault
}

// Generate builds a schedule from a seed: a stream of client proposals with
// crashes, recoveries and network partitions scattered through it.
func Generate(seed int64, nodes int, until int64) Schedule {
	s := newStream(seed)
	schedule := Schedule{Seed: seed, Nodes: nodes, Until: until}

	// Client traffic, at a steady-ish rate.
	for t := int64(300); t < until; t += s.int64n(120, 400) {
		schedule.Faults = append(schedule.Faults, Fault{
			At:   t,
			Kind: Propose,
			Cmd:  fmt.Sprintf("v%d", len(schedule.Faults)),
		})
	}

	// Crashes, each followed by a recovery so the cluster can make progress.
	for t := int64(500); t < until; t += s.int64n(400, 1600) {
		if !s.chance(55) {
			continue
		}
		node := s.intn(nodes)
		down := s.int64n(200, 1200)
		schedule.Faults = append(schedule.Faults,
			Fault{At: t, Kind: Crash, Node: node},
			Fault{At: t + down, Kind: Recover, Node: node},
		)
	}

	// Partitions: split a random non-empty minority off from the rest.
	for t := int64(700); t < until; t += s.int64n(600, 2000) {
		if !s.chance(45) {
			continue
		}
		var side []int
		for n := 0; n < nodes; n++ {
			if s.chance(40) {
				side = append(side, n)
			}
		}
		if len(side) == 0 || len(side) == nodes {
			continue
		}
		held := s.int64n(300, 1500)
		schedule.Faults = append(schedule.Faults,
			Fault{At: t, Kind: Partition, Side: side},
			Fault{At: t + held, Kind: Heal},
		)
	}

	sortFaults(schedule.Faults)
	return schedule
}

// sortFaults orders by time, then by kind, then by node, so the order is
// total and does not depend on how the slice was built.
func sortFaults(faults []Fault) {
	for i := 1; i < len(faults); i++ {
		for j := i; j > 0 && less(faults[j], faults[j-1]); j-- {
			faults[j], faults[j-1] = faults[j-1], faults[j]
		}
	}
}

func less(a, b Fault) bool {
	if a.At != b.At {
		return a.At < b.At
	}
	if a.Kind != b.Kind {
		return a.Kind < b.Kind
	}
	return a.Node < b.Node
}

// Without returns a copy of the schedule with the fault at index i removed.
func (s Schedule) Without(indices map[int]bool) Schedule {
	out := s
	out.Faults = nil
	for i, f := range s.Faults {
		if !indices[i] {
			out.Faults = append(out.Faults, f)
		}
	}
	return out
}

func (s Schedule) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed %d, %d nodes, %d ms, %d events\n", s.Seed, s.Nodes, s.Until, len(s.Faults))
	for _, f := range s.Faults {
		fmt.Fprintf(&b, "  %s\n", f)
	}
	return b.String()
}
