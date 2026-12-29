// Package sim runs a cluster of raft nodes against a hostile, but entirely
// repeatable, network.
//
// Nothing here uses goroutines, channels or the wall clock. Time is an
// integer the loop advances by hand, and every decision the network makes is
// derived from the seed. Two runs of the same schedule produce byte-identical
// histories, which is the whole point: a failure found on seed 41 can be
// looked at again as many times as it takes to understand it.
package sim

import (
	"container/heap"
	"fmt"

	"github.com/isharmamudit/keelhaul/raft"
)

const (
	TickMS         = 20  // how often the loop looks at the nodes
	HeartbeatMS    = 100 // leader heartbeat interval
	ElectionMinMS  = 300 // shortest election timeout
	ElectionSpanMS = 300 // random spread added to it
	MinDelayMS     = 5   // fastest a message can arrive
	MaxDelayMS     = 60  // slowest, when it is not dropped outright
)

// Options tune the run beyond what the schedule describes.
type Options struct {
	Bugs             raft.Bug
	DropPercent      int // messages discarded by the network
	DuplicatePercent int // messages delivered twice
	Trace            bool
}

// Result is everything observed during one run.
type Result struct {
	Schedule   Schedule
	Violation  *Violation
	Elapsed    int64
	Delivered  int
	Dropped    int
	Duplicated int
	Elections  int
	Committed  int
	Trace      []string
}

func (r Result) Failed() bool { return r.Violation != nil }

type pair struct{ from, to int }

type inflight struct {
	at  int64
	seq uint64
	msg raft.Message
}

type queue []inflight

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq // a total order, so ties never vary
}
func (q queue) Swap(i, j int)       { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x interface{}) { *q = append(*q, x.(inflight)) }
func (q *queue) Pop() interface{} {
	old := *q
	item := old[len(old)-1]
	*q = old[:len(old)-1]
	return item
}

type simulation struct {
	schedule Schedule
	opt      Options
	seed     uint64

	now     int64
	nodes   []*raft.Node
	crashed []bool
	beat    []int64
	side    map[int]bool // one half of a partition; nil when healed

	pending queue
	sent    map[pair]uint64
	seq     uint64

	history *History
	result  Result
}

// Run executes a schedule and reports what happened.
func Run(schedule Schedule, opt Options) Result {
	s := &simulation{
		schedule: schedule,
		opt:      opt,
		seed:     uint64(schedule.Seed),
		sent:     map[pair]uint64{},
		history:  NewHistory(),
	}
	s.result.Schedule = schedule

	ids := make([]int, schedule.Nodes)
	for i := range ids {
		ids[i] = i
	}
	s.nodes = make([]*raft.Node, schedule.Nodes)
	s.crashed = make([]bool, schedule.Nodes)
	s.beat = make([]int64, schedule.Nodes)
	for i := range s.nodes {
		s.nodes[i] = raft.NewNode(i, ids, opt.Bugs)
		s.resetElection(i)
	}

	next := 0
	for s.now = 0; s.now <= schedule.Until; s.now += TickMS {
		// 1. whatever the world does to the cluster at this instant
		for next < len(schedule.Faults) && schedule.Faults[next].At <= s.now {
			s.apply(schedule.Faults[next])
			next++
		}
		// 2. messages that have arrived
		s.deliver()
		// 3. the nodes' own timers
		for id := range s.nodes {
			s.tick(id)
		}
		// 4. has anything contradicted itself?
		if v := s.history.Check(s.nodes, s.now); v != nil {
			s.result.Violation = v
			break
		}
	}

	s.result.Elapsed = s.now
	s.result.Committed = s.history.Committed()
	return s.result
}

func (s *simulation) tracef(format string, args ...interface{}) {
	if s.opt.Trace {
		s.result.Trace = append(s.result.Trace, fmt.Sprintf("t=%-6d ", s.now)+fmt.Sprintf(format, args...))
	}
}

func (s *simulation) resetElection(id int) {
	// Derived from the term as well as the node, so a split vote does not
	// repeat the same timings and deadlock the election forever.
	h := mix(s.seed, 0xe1ec, uint64(id), s.nodes[id].CurrentTerm)
	s.nodes[id].ElectionDeadline = s.now + ElectionMinMS + int64(h%ElectionSpanMS)
}

func (s *simulation) apply(f Fault) {
	switch f.Kind {
	case Propose:
		for _, n := range s.nodes {
			if n.Role == raft.Leader && !s.crashed[n.ID] {
				if out, ok := n.Propose(f.Cmd); ok {
					s.tracef("client proposes %q to leader %d", f.Cmd, n.ID)
					s.send(out)
				}
				return
			}
		}
		s.tracef("client proposes %q but there is no leader", f.Cmd)
	case Crash:
		if !s.crashed[f.Node] {
			s.crashed[f.Node] = true
			s.tracef("node %d crashes", f.Node)
		}
	case Recover:
		if s.crashed[f.Node] {
			s.crashed[f.Node] = false
			s.nodes[f.Node].Restart()
			s.resetElection(f.Node)
			s.tracef("node %d recovers", f.Node)
		}
	case Partition:
		s.side = map[int]bool{}
		for _, n := range f.Side {
			s.side[n] = true
		}
		s.tracef("network splits %v from the rest", f.Side)
	case Heal:
		if s.side != nil {
			s.side = nil
			s.tracef("network heals")
		}
	}
}

// reachable reports whether a message can cross the current partition.
func (s *simulation) reachable(from, to int) bool {
	if s.side == nil {
		return true
	}
	return s.side[from] == s.side[to]
}

func (s *simulation) send(msgs []raft.Message) {
	for _, m := range msgs {
		key := pair{m.From, m.To}
		s.sent[key]++
		// The message's identity, not a position in a stream. This is what
		// lets the shrinker drop an unrelated event without disturbing how
		// every other message behaves.
		id := mix(s.seed, uint64(m.From), uint64(m.To), s.sent[key])

		if !s.reachable(m.From, m.To) {
			s.result.Dropped++
			continue
		}
		if s.opt.DropPercent > 0 && int(mix(id, 1)%100) < s.opt.DropPercent {
			s.result.Dropped++
			continue
		}
		s.push(m, id, 0)
		if s.opt.DuplicatePercent > 0 && int(mix(id, 2)%100) < s.opt.DuplicatePercent {
			s.result.Duplicated++
			s.push(m, id, 3) // a second copy, with its own delay
		}
	}
}

func (s *simulation) push(m raft.Message, id uint64, salt uint64) {
	delay := MinDelayMS + int64(mix(id, 7+salt)%(MaxDelayMS-MinDelayMS+1))
	s.seq++
	heap.Push(&s.pending, inflight{at: s.now + delay, seq: s.seq, msg: m})
}

func (s *simulation) deliver() {
	for s.pending.Len() > 0 && s.pending[0].at <= s.now {
		item := heap.Pop(&s.pending).(inflight)
		m := item.msg
		// A crashed node is not listening, and a partition that appeared
		// while the message was in flight still stops it.
		if s.crashed[m.To] || !s.reachable(m.From, m.To) {
			s.result.Dropped++
			continue
		}
		s.result.Delivered++
		node := s.nodes[m.To]
		before := node.CurrentTerm
		out := node.Step(m)
		if node.CurrentTerm > before || node.SawLeader {
			s.resetElection(m.To)
			node.SawLeader = false
		}
		s.send(out)
	}
}

func (s *simulation) tick(id int) {
	if s.crashed[id] {
		return
	}
	n := s.nodes[id]
	if n.Role == raft.Leader {
		if s.now >= s.beat[id] {
			s.beat[id] = s.now + HeartbeatMS
			s.send(n.Tick(s.now))
		}
		return
	}
	if s.now >= n.ElectionDeadline {
		was := n.CurrentTerm
		out := n.Tick(s.now)
		if n.CurrentTerm > was {
			s.result.Elections++
			s.tracef("node %d starts an election for term %d", id, n.CurrentTerm)
		}
		s.resetElection(id)
		if n.Role == raft.Leader {
			s.beat[id] = s.now + HeartbeatMS
		}
		s.send(out)
	}
}
