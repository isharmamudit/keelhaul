// Package raft is a small leader-based replicated log.
//
// It is deliberately written as a pure state machine: no goroutines, no
// sockets, no calls to time.Now. Every input arrives through Step or Tick and
// every output is a slice of messages to send. That is what makes the
// simulator in the sim package able to replay a run exactly.
package raft

import "sort"

// MaxEntriesPerAppend caps how much of the log one AppendEntries carries.
//
// Every real implementation batches, and it matters here for more than
// realism: with an unbounded batch a follower that accepts an append is
// always brought fully up to date, so an entry can never sit replicated on
// only some of the cluster. That state is the precondition for a whole
// family of bugs, Figure 8 of the Raft paper among them.
const MaxEntriesPerAppend = 3

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// Bug is a bitmask of deliberately injected defects.
//
// These exist to answer the question a fault injector always has to answer:
// how do you know the harness would notice if something were wrong? Each one
// is a real mistake that has been made in real Raft implementations, and each
// should produce a safety violation that the checker catches.
type Bug uint16

const (
	BugNone Bug = 0
	// BugVoteWithoutLogCheck grants a vote without checking that the
	// candidate's log is at least as up to date as the voter's. A candidate
	// missing committed entries can then win and overwrite them.
	BugVoteWithoutLogCheck Bug = 1 << iota
	// BugCommitPreviousTerm commits an entry from an earlier term purely
	// because a majority stores it. This is the bug Figure 8 of the Raft
	// paper exists to warn about.
	BugCommitPreviousTerm
	// BugForgetVote does not remember that a vote was already cast this
	// term, so the node can vote twice and elect two leaders at once.
	BugForgetVote
	// BugTruncateMatching truncates the log at the append point even when
	// the existing entries agree, discarding committed entries.
	BugTruncateMatching
	// BugBlindCommit trusts the leader's commit index without bounding it
	// by what this node actually stores.
	BugBlindCommit
	// BugAcceptStaleTerm accepts an AppendEntries from an older term, so a
	// deposed leader can still overwrite logs.
	BugAcceptStaleTerm
)

// Names of every injectable bug, in a fixed order so output is stable.
var AllBugs = []struct {
	Bug  Bug
	Name string
	Note string
}{
	{BugVoteWithoutLogCheck, "vote-without-log-check", "grants a vote to a candidate whose log is behind"},
	{BugCommitPreviousTerm, "commit-previous-term", "commits an earlier term's entry on replica count alone"},
	{BugForgetVote, "forget-vote", "forgets it already voted this term, so it votes twice"},
	{BugTruncateMatching, "truncate-matching", "truncates the log even where entries already agree"},
	{BugBlindCommit, "blind-commit", "adopts the leader's commit index unbounded by its own log"},
	{BugAcceptStaleTerm, "accept-stale-term", "accepts AppendEntries from a superseded term"},
}

func (b Bug) has(flag Bug) bool { return b&flag != 0 }

// Node is one replica.
type Node struct {
	ID    int
	Peers []int // sorted, excludes ID

	Role        Role
	CurrentTerm uint64
	VotedFor    int // -1 when this node has not voted this term
	Log         Log

	CommitIndex uint64
	LastApplied uint64

	// Leader state, keyed by peer id. Never ranged over directly - always
	// walked through Peers - because Go randomises map iteration order and
	// that would make runs unrepeatable.
	NextIndex  map[int]uint64
	MatchIndex map[int]uint64

	votes map[int]bool

	// ElectionDeadline is virtual time, set by the simulator.
	ElectionDeadline int64

	// SawLeader is raised when this node hears from a legitimate leader or
	// grants a vote. The simulator reads it and pushes the election
	// deadline back. Without this a follower keeps timing out underneath a
	// perfectly healthy leader and the cluster never settles - safety
	// survives, but nothing ever gets done.
	SawLeader bool

	Bugs Bug
}

func NewNode(id int, peers []int, bugs Bug) *Node {
	others := make([]int, 0, len(peers))
	for _, p := range peers {
		if p != id {
			others = append(others, p)
		}
	}
	sort.Ints(others)
	return &Node{
		ID:         id,
		Peers:      others,
		Role:       Follower,
		VotedFor:   -1,
		NextIndex:  map[int]uint64{},
		MatchIndex: map[int]uint64{},
		votes:      map[int]bool{},
		Bugs:       bugs,
	}
}

func (n *Node) quorum() int { return (len(n.Peers)+1)/2 + 1 }

// becomeFollower steps down to a new, higher term.
func (n *Node) becomeFollower(term uint64) {
	n.CurrentTerm = term
	n.Role = Follower
	n.VotedFor = -1
	n.votes = map[int]bool{}
}

// upToDate implements the Raft rule for whether a candidate's log is at
// least as current as this node's.
func (n *Node) upToDate(lastIndex, lastTerm uint64) bool {
	myTerm := n.Log.LastTerm()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= n.Log.LastIndex()
}

// Tick is called by the simulator when virtual time reaches a deadline.
func (n *Node) Tick(now int64) []Message {
	switch n.Role {
	case Leader:
		return n.heartbeats()
	default:
		if now >= n.ElectionDeadline {
			return n.startElection()
		}
	}
	return nil
}

func (n *Node) startElection() []Message {
	n.CurrentTerm++
	n.Role = Candidate
	n.VotedFor = n.ID
	n.votes = map[int]bool{n.ID: true}

	if len(n.Peers) == 0 {
		n.becomeLeader()
		return nil
	}
	out := make([]Message, 0, len(n.Peers))
	for _, peer := range n.Peers {
		out = append(out, Message{
			Kind:         RequestVote,
			From:         n.ID,
			To:           peer,
			Term:         n.CurrentTerm,
			LastLogIndex: n.Log.LastIndex(),
			LastLogTerm:  n.Log.LastTerm(),
		})
	}
	return out
}

func (n *Node) becomeLeader() {
	n.Role = Leader
	n.NextIndex = map[int]uint64{}
	n.MatchIndex = map[int]uint64{}
	for _, peer := range n.Peers {
		n.NextIndex[peer] = n.Log.LastIndex() + 1
		n.MatchIndex[peer] = 0
	}
}

func (n *Node) heartbeats() []Message {
	out := make([]Message, 0, len(n.Peers))
	for _, peer := range n.Peers {
		out = append(out, n.appendTo(peer))
	}
	return out
}

func (n *Node) appendTo(peer int) Message {
	next := n.NextIndex[peer]
	if next == 0 {
		next = 1
	}
	prevIndex := next - 1
	prevTerm, _ := n.Log.TermAt(prevIndex)
	entries := n.Log.Slice(next)
	if len(entries) > MaxEntriesPerAppend {
		entries = entries[:MaxEntriesPerAppend]
	}
	return Message{
		Kind:         AppendEntries,
		From:         n.ID,
		To:           peer,
		Term:         n.CurrentTerm,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: n.CommitIndex,
	}
}

// Propose appends a client command. Only a leader accepts one.
func (n *Node) Propose(command string) ([]Message, bool) {
	if n.Role != Leader {
		return nil, false
	}
	n.Log.Append(n.CurrentTerm, command)
	return n.heartbeats(), true
}

// Step processes one incoming message and returns what to send back.
func (n *Node) Step(m Message) []Message {
	// Any message from a later term makes this node a follower first.
	if m.Term > n.CurrentTerm {
		n.becomeFollower(m.Term)
	}

	switch m.Kind {
	case RequestVote:
		return n.stepRequestVote(m)
	case RequestVoteReply:
		return n.stepVoteReply(m)
	case AppendEntries:
		return n.stepAppend(m)
	case AppendEntriesReply:
		return n.stepAppendReply(m)
	}
	return nil
}

func (n *Node) stepRequestVote(m Message) []Message {
	reply := Message{
		Kind: RequestVoteReply,
		From: n.ID,
		To:   m.From,
		Term: n.CurrentTerm,
	}
	if m.Term < n.CurrentTerm {
		return []Message{reply}
	}
	free := n.VotedFor == -1 || n.VotedFor == m.From
	if n.Bugs.has(BugForgetVote) {
		free = true // forgets it already voted this term
	}
	current := n.Bugs.has(BugVoteWithoutLogCheck) || n.upToDate(m.LastLogIndex, m.LastLogTerm)
	if free && current {
		n.VotedFor = m.From
		reply.Granted = true
		n.SawLeader = true // do not campaign against someone just voted for
	}
	return []Message{reply}
}

func (n *Node) stepVoteReply(m Message) []Message {
	if n.Role != Candidate || m.Term != n.CurrentTerm || !m.Granted {
		return nil
	}
	n.votes[m.From] = true
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
		return n.heartbeats()
	}
	return nil
}

func (n *Node) stepAppend(m Message) []Message {
	reply := Message{
		Kind: AppendEntriesReply,
		From: n.ID,
		To:   m.From,
		Term: n.CurrentTerm,
	}
	if m.Term < n.CurrentTerm && !n.Bugs.has(BugAcceptStaleTerm) {
		return []Message{reply}
	}
	// A valid leader exists for this term, so stand down if campaigning
	// and stop counting down to an election.
	if n.Role == Candidate {
		n.Role = Follower
	}
	n.SawLeader = true

	if !n.Log.Matches(m.PrevLogIndex, m.PrevLogTerm) {
		return []Message{reply}
	}

	n.appendEntries(m)

	reply.Success = true
	reply.MatchIndex = m.PrevLogIndex + uint64(len(m.Entries))

	if m.LeaderCommit > n.CommitIndex {
		if n.Bugs.has(BugBlindCommit) {
			n.CommitIndex = m.LeaderCommit
		} else {
			// Bounded by the last entry THIS message covers, not by the
			// length of the log. A follower can be holding stale entries
			// past the end of the batch; they are not covered by the
			// leader's commit index and committing them loses data.
			lastNew := m.PrevLogIndex + uint64(len(m.Entries))
			n.CommitIndex = min64(m.LeaderCommit, lastNew)
		}
	}
	return []Message{reply}
}

// appendEntries splices the leader's entries in, keeping any prefix that
// already agrees. Truncating blindly here is a classic way to lose committed
// data when a stale heartbeat arrives after newer entries.
func (n *Node) appendEntries(m Message) {
	if n.Bugs.has(BugTruncateMatching) && len(m.Entries) > 0 {
		n.Log.TruncateFrom(m.PrevLogIndex + 1)
		for _, e := range m.Entries {
			n.Log.Append(e.Term, e.Command)
		}
		return
	}
	for i, entry := range m.Entries {
		index := m.PrevLogIndex + uint64(i) + 1
		if existing, ok := n.Log.At(index); ok {
			if existing.Term == entry.Term {
				continue // already agrees, leave it alone
			}
			n.Log.TruncateFrom(index) // genuine conflict
		}
		n.Log.Append(entry.Term, entry.Command)
	}
}

func (n *Node) stepAppendReply(m Message) []Message {
	if n.Role != Leader || m.Term != n.CurrentTerm {
		return nil
	}
	if !m.Success {
		if next := n.NextIndex[m.From]; next > 1 {
			n.NextIndex[m.From] = next - 1
		}
		return []Message{n.appendTo(m.From)}
	}
	n.MatchIndex[m.From] = m.MatchIndex
	n.NextIndex[m.From] = m.MatchIndex + 1
	n.advanceCommit()
	return nil
}

// advanceCommit moves the commit index to the highest entry stored on a
// majority. The term check is the part that matters: without it, an entry
// from an earlier term can look committed and then be overwritten.
func (n *Node) advanceCommit() {
	for index := n.Log.LastIndex(); index > n.CommitIndex; index-- {
		entry, ok := n.Log.At(index)
		if !ok {
			continue
		}
		if entry.Term != n.CurrentTerm && !n.Bugs.has(BugCommitPreviousTerm) {
			continue
		}
		count := 1 // the leader itself
		for _, peer := range n.Peers {
			if n.MatchIndex[peer] >= index {
				count++
			}
		}
		if count >= n.quorum() {
			n.CommitIndex = index
			return
		}
	}
}

func min64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}

// Restart models a node coming back after a crash.
//
// The log, the current term and the vote survive - Raft requires those to be
// on disk before an RPC is answered. Everything else is volatile and is
// rebuilt, which is precisely the part that makes crashes interesting: a
// recovered node has to rediscover what was committed.
func (n *Node) Restart() {
	n.Role = Follower
	n.CommitIndex = 0
	n.LastApplied = 0
	n.NextIndex = map[int]uint64{}
	n.MatchIndex = map[int]uint64{}
	n.votes = map[int]bool{}
}
