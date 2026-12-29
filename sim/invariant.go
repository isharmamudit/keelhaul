package sim

import (
	"fmt"

	"github.com/isharmamudit/keelhaul/raft"
)

// Violation is a safety property that stopped holding.
type Violation struct {
	At       int64
	Property string
	Detail   string
}

func (v *Violation) Error() string {
	return fmt.Sprintf("%s violated at t=%d: %s", v.Property, v.At, v.Detail)
}

// History watches the cluster and remembers enough to tell when it has
// contradicted itself.
type History struct {
	// committed[i] is the entry the first node to commit index i had there.
	committed map[uint64]raft.Entry
	// leaders[term] is the node that was first seen leading in that term.
	leaders map[uint64]int
}

func NewHistory() *History {
	return &History{
		committed: map[uint64]raft.Entry{},
		leaders:   map[uint64]int{},
	}
}

// Committed reports how many indexes have ever been committed by anyone.
func (h *History) Committed() int { return len(h.committed) }

// Check runs every safety property against the current state of the cluster
// and returns the first violation it finds.
func (h *History) Check(nodes []*raft.Node, now int64) *Violation {
	if v := h.checkElectionSafety(nodes, now); v != nil {
		return v
	}
	if v := h.checkCommitBounded(nodes, now); v != nil {
		return v
	}
	if v := h.checkStateMachineSafety(nodes, now); v != nil {
		return v
	}
	if v := h.checkLogMatching(nodes, now); v != nil {
		return v
	}
	return nil
}

// Election Safety: at most one leader can be elected in a given term.
func (h *History) checkElectionSafety(nodes []*raft.Node, now int64) *Violation {
	for _, n := range nodes {
		if n.Role != raft.Leader {
			continue
		}
		if first, seen := h.leaders[n.CurrentTerm]; seen && first != n.ID {
			return &Violation{
				At:       now,
				Property: "Election Safety",
				Detail: fmt.Sprintf("nodes %d and %d both lead term %d",
					first, n.ID, n.CurrentTerm),
			}
		}
		h.leaders[n.CurrentTerm] = n.ID
	}
	return nil
}

// A node cannot have committed more than it stores.
func (h *History) checkCommitBounded(nodes []*raft.Node, now int64) *Violation {
	for _, n := range nodes {
		if n.CommitIndex > n.Log.LastIndex() {
			return &Violation{
				At:       now,
				Property: "Commit Bound",
				Detail: fmt.Sprintf("node %d commits to %d but its log ends at %d",
					n.ID, n.CommitIndex, n.Log.LastIndex()),
			}
		}
	}
	return nil
}

// State Machine Safety: no two nodes may commit different entries at the
// same index.
//
// Only entries a node has actually committed are compared. It is perfectly
// legal, and happens constantly, for a lagging node to hold a different
// uncommitted entry at an index another node has already committed - it has
// simply not been caught up yet. Comparing whole logs here would report that
// as a violation and the checker would be useless.
func (h *History) checkStateMachineSafety(nodes []*raft.Node, now int64) *Violation {
	for _, n := range nodes {
		for index := uint64(1); index <= n.CommitIndex && index <= n.Log.LastIndex(); index++ {
			entry, ok := n.Log.At(index)
			if !ok {
				continue
			}
			previous, seen := h.committed[index]
			if !seen {
				h.committed[index] = entry
				continue
			}
			if previous.Term != entry.Term || previous.Command != entry.Command {
				return &Violation{
					At:       now,
					Property: "State Machine Safety",
					Detail: fmt.Sprintf(
						"index %d committed as (term %d, %q) but node %d now commits (term %d, %q)",
						index, previous.Term, previous.Command,
						n.ID, entry.Term, entry.Command),
				}
			}
		}
	}
	return nil
}

// Log Matching: if two logs hold an entry with the same index and term, the
// entries are identical. This one holds at all times, committed or not.
func (h *History) checkLogMatching(nodes []*raft.Node, now int64) *Violation {
	for i := 0; i < len(nodes); i++ {
		for j := i + 1; j < len(nodes); j++ {
			a, b := nodes[i], nodes[j]
			limit := a.Log.LastIndex()
			if b.Log.LastIndex() < limit {
				limit = b.Log.LastIndex()
			}
			for index := uint64(1); index <= limit; index++ {
				ea, _ := a.Log.At(index)
				eb, _ := b.Log.At(index)
				if ea.Term == eb.Term && ea.Command != eb.Command {
					return &Violation{
						At:       now,
						Property: "Log Matching",
						Detail: fmt.Sprintf(
							"index %d term %d is %q on node %d but %q on node %d",
							index, ea.Term, ea.Command, a.ID, eb.Command, b.ID),
					}
				}
			}
		}
	}
	return nil
}
