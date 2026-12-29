package raft

import "testing"

func cluster(n int, bugs Bug) []*Node {
	ids := make([]int, n)
	for i := range ids {
		ids[i] = i
	}
	nodes := make([]*Node, n)
	for i := range nodes {
		nodes[i] = NewNode(i, ids, bugs)
	}
	return nodes
}

// -- the log ---------------------------------------------------------------

func TestLogIndexingIsOneBased(t *testing.T) {
	var l Log
	l.Append(1, "a", "b")
	if got := l.LastIndex(); got != 2 {
		t.Fatalf("LastIndex = %d, want 2", got)
	}
	e, ok := l.At(1)
	if !ok || e.Command != "a" || e.Index != 1 {
		t.Fatalf("At(1) = %+v, %v", e, ok)
	}
	if _, ok := l.At(0); ok {
		t.Error("index 0 should not hold an entry")
	}
	if _, ok := l.At(3); ok {
		t.Error("index past the end should not resolve")
	}
}

func TestEmptyLogMatchesTheSentinel(t *testing.T) {
	var l Log
	if !l.Matches(0, 0) {
		t.Error("an empty log must match prevLogIndex 0, prevLogTerm 0")
	}
	if l.Matches(1, 1) {
		t.Error("an empty log must not match a real index")
	}
}

func TestTruncateFromDropsTheRest(t *testing.T) {
	var l Log
	l.Append(1, "a", "b", "c")
	l.TruncateFrom(2)
	if l.LastIndex() != 1 {
		t.Fatalf("after truncating at 2, LastIndex = %d, want 1", l.LastIndex())
	}
	l.TruncateFrom(9) // past the end is a no-op, not a panic
	if l.LastIndex() != 1 {
		t.Error("truncating past the end should change nothing")
	}
}

func TestEntriesIsACopy(t *testing.T) {
	var l Log
	l.Append(1, "a")
	got := l.Entries()
	got[0].Command = "tampered"
	if e, _ := l.At(1); e.Command != "a" {
		t.Error("Entries() handed out a view into the log itself")
	}
}

// -- elections -------------------------------------------------------------

func TestElectionNeedsAMajority(t *testing.T) {
	nodes := cluster(5, BugNone)
	candidate := nodes[0]
	candidate.Tick(10_000) // force the timeout

	if candidate.Role != Candidate {
		t.Fatalf("role = %v, want candidate", candidate.Role)
	}
	// One vote on top of its own is not enough in a cluster of five.
	candidate.Step(Message{Kind: RequestVoteReply, From: 1, Term: candidate.CurrentTerm, Granted: true})
	if candidate.Role == Leader {
		t.Fatal("two of five votes should not win")
	}
	candidate.Step(Message{Kind: RequestVoteReply, From: 2, Term: candidate.CurrentTerm, Granted: true})
	if candidate.Role != Leader {
		t.Fatal("three of five votes should win")
	}
}

func TestANodeVotesOnlyOncePerTerm(t *testing.T) {
	voter := cluster(3, BugNone)[0]
	first := voter.Step(Message{Kind: RequestVote, From: 1, Term: 1})
	if !first[0].Granted {
		t.Fatal("the first request of a term should be granted")
	}
	second := voter.Step(Message{Kind: RequestVote, From: 2, Term: 1})
	if second[0].Granted {
		t.Error("a second candidate in the same term must be refused")
	}
}

func TestForgetVoteBugAllowsTwoLeaders(t *testing.T) {
	voter := cluster(3, BugForgetVote)[0]
	a := voter.Step(Message{Kind: RequestVote, From: 1, Term: 1})
	b := voter.Step(Message{Kind: RequestVote, From: 2, Term: 1})
	if !a[0].Granted || !b[0].Granted {
		t.Fatal("the injected defect is supposed to grant both")
	}
}

func TestAVoteNeedsAnUpToDateLog(t *testing.T) {
	voter := cluster(3, BugNone)[0]
	voter.Log.Append(2, "a", "b") // two entries at term 2

	behind := voter.Step(Message{Kind: RequestVote, From: 1, Term: 3, LastLogIndex: 1, LastLogTerm: 1})
	if behind[0].Granted {
		t.Error("a candidate with an older log must be refused")
	}

	fresh := cluster(3, BugNone)[0]
	fresh.Log.Append(2, "a", "b")
	ahead := fresh.Step(Message{Kind: RequestVote, From: 1, Term: 3, LastLogIndex: 2, LastLogTerm: 2})
	if !ahead[0].Granted {
		t.Error("a candidate with an equally current log should be granted")
	}
}

func TestVoteWithoutLogCheckBugIgnoresTheLog(t *testing.T) {
	voter := cluster(3, BugVoteWithoutLogCheck)[0]
	voter.Log.Append(5, "a", "b")
	reply := voter.Step(Message{Kind: RequestVote, From: 1, Term: 6, LastLogIndex: 0, LastLogTerm: 0})
	if !reply[0].Granted {
		t.Error("the injected defect is supposed to ignore up-to-dateness")
	}
}

func TestAHigherTermForcesAStepDown(t *testing.T) {
	leader := cluster(3, BugNone)[0]
	leader.Tick(10_000)
	leader.Step(Message{Kind: RequestVoteReply, From: 1, Term: leader.CurrentTerm, Granted: true})
	if leader.Role != Leader {
		t.Fatal("expected a leader to set the scene")
	}
	leader.Step(Message{Kind: AppendEntries, From: 2, Term: leader.CurrentTerm + 5})
	if leader.Role != Follower {
		t.Error("a message from a later term must force a step down")
	}
	if leader.VotedFor != -1 {
		t.Error("a new term starts with no vote cast")
	}
}

// -- replication -----------------------------------------------------------

func TestAppendRejectsAGapInTheLog(t *testing.T) {
	follower := cluster(3, BugNone)[0]
	reply := follower.Step(Message{
		Kind: AppendEntries, From: 1, Term: 1,
		PrevLogIndex: 5, PrevLogTerm: 1,
		Entries: []Entry{{Term: 1, Command: "x"}},
	})
	if reply[0].Success {
		t.Error("an append whose previous entry is missing must be refused")
	}
}

func TestAppendKeepsAMatchingPrefix(t *testing.T) {
	follower := cluster(3, BugNone)[0]
	follower.Log.Append(1, "a", "b", "c")

	// A delayed message re-sends entries the follower already has. Its own
	// longer tail must survive.
	follower.Step(Message{
		Kind: AppendEntries, From: 1, Term: 1,
		PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []Entry{{Term: 1, Command: "a"}},
	})
	if follower.Log.LastIndex() != 3 {
		t.Fatalf("log length = %d, want 3; a matching prefix was truncated", follower.Log.LastIndex())
	}
}

func TestAppendTruncatesOnAGenuineConflict(t *testing.T) {
	follower := cluster(3, BugNone)[0]
	follower.Log.Append(1, "a", "b", "c")
	follower.Step(Message{
		Kind: AppendEntries, From: 1, Term: 2,
		PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Term: 2, Command: "x"}},
	})
	if follower.Log.LastIndex() != 2 {
		t.Fatalf("log length = %d, want 2", follower.Log.LastIndex())
	}
	if e, _ := follower.Log.At(2); e.Command != "x" {
		t.Errorf("index 2 = %q, want the leader's entry", e.Command)
	}
}

// This is the bug the simulator found in the first version of this package.
func TestCommitIndexIsBoundedByTheBatch(t *testing.T) {
	follower := cluster(3, BugNone)[0]
	follower.Log.Append(1, "a", "b", "stale", "stale2")

	// The leader resends only the first two entries but says it has
	// committed four. The follower holds two further entries the leader
	// never sent; they must not be swept into the commit index.
	follower.Step(Message{
		Kind: AppendEntries, From: 1, Term: 1,
		PrevLogIndex: 0, PrevLogTerm: 0,
		Entries:      []Entry{{Term: 1, Command: "a"}, {Term: 1, Command: "b"}},
		LeaderCommit: 4,
	})
	if follower.CommitIndex != 2 {
		t.Fatalf("CommitIndex = %d, want 2 - entries past the batch are not covered",
			follower.CommitIndex)
	}
}

func TestBlindCommitBugIgnoresTheBound(t *testing.T) {
	follower := cluster(3, BugBlindCommit)[0]
	follower.Step(Message{
		Kind: AppendEntries, From: 1, Term: 1,
		PrevLogIndex: 0, PrevLogTerm: 0, LeaderCommit: 9,
	})
	if follower.CommitIndex != 9 {
		t.Error("the injected defect is supposed to adopt the leader's index wholesale")
	}
}

func TestALeaderWillNotCommitAnEarlierTermOnCountAlone(t *testing.T) {
	leader := cluster(3, BugNone)[0]
	leader.Log.Append(1, "old") // inherited from a previous term
	leader.CurrentTerm = 2
	leader.Role = Leader
	leader.NextIndex = map[int]uint64{1: 2, 2: 2}
	leader.MatchIndex = map[int]uint64{1: 1, 2: 1} // a majority stores it

	leader.Step(Message{Kind: AppendEntriesReply, From: 1, Term: 2, Success: true, MatchIndex: 1})
	if leader.CommitIndex != 0 {
		t.Fatalf("CommitIndex = %d; an earlier term's entry must not be committed on replica count",
			leader.CommitIndex)
	}

	// Once an entry from the leader's own term is replicated, the prefix
	// goes with it.
	leader.Log.Append(2, "mine")
	leader.Step(Message{Kind: AppendEntriesReply, From: 1, Term: 2, Success: true, MatchIndex: 2})
	if leader.CommitIndex != 2 {
		t.Fatalf("CommitIndex = %d, want 2", leader.CommitIndex)
	}
}

func TestCommitPreviousTermBugCommitsOnCountAlone(t *testing.T) {
	leader := cluster(3, BugCommitPreviousTerm)[0]
	leader.Log.Append(1, "old")
	leader.CurrentTerm = 2
	leader.Role = Leader
	leader.NextIndex = map[int]uint64{1: 2, 2: 2}
	leader.MatchIndex = map[int]uint64{1: 1, 2: 0}
	leader.Step(Message{Kind: AppendEntriesReply, From: 1, Term: 2, Success: true, MatchIndex: 1})
	if leader.CommitIndex != 1 {
		t.Error("the injected defect is supposed to commit the earlier term")
	}
}

func TestAppendBatchIsCapped(t *testing.T) {
	leader := cluster(3, BugNone)[0]
	leader.Role = Leader
	leader.CurrentTerm = 1
	leader.NextIndex = map[int]uint64{1: 1, 2: 1}
	leader.MatchIndex = map[int]uint64{1: 0, 2: 0}
	for i := 0; i < 20; i++ {
		leader.Log.Append(1, "v")
	}
	for _, m := range leader.Tick(0) {
		if len(m.Entries) > MaxEntriesPerAppend {
			t.Fatalf("batch carried %d entries, cap is %d", len(m.Entries), MaxEntriesPerAppend)
		}
	}
}

func TestRestartKeepsTheLogAndDropsVolatileState(t *testing.T) {
	n := cluster(3, BugNone)[0]
	n.Log.Append(3, "a", "b")
	n.CurrentTerm = 3
	n.VotedFor = 2
	n.Role = Leader
	n.CommitIndex = 2

	n.Restart()

	if n.Log.LastIndex() != 2 || n.CurrentTerm != 3 || n.VotedFor != 2 {
		t.Error("the log, the term and the vote must survive a restart")
	}
	if n.Role != Follower || n.CommitIndex != 0 {
		t.Error("volatile state must be rebuilt after a restart")
	}
}

func TestProposeOnlyWorksOnALeader(t *testing.T) {
	n := cluster(3, BugNone)[0]
	if _, ok := n.Propose("x"); ok {
		t.Error("a follower must not accept a client command")
	}
	n.Role = Leader
	n.NextIndex = map[int]uint64{1: 1, 2: 1}
	if _, ok := n.Propose("x"); !ok {
		t.Error("a leader should accept a client command")
	}
}
