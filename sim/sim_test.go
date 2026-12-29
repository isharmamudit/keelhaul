package sim

import (
	"reflect"
	"testing"

	"github.com/isharmamudit/keelhaul/raft"
)

var clean = Options{DropPercent: 5, DuplicatePercent: 5}

// -- determinism, which everything else rests on ---------------------------

func TestTheSameScheduleAlwaysRunsTheSameWay(t *testing.T) {
	schedule := Generate(99, 5, 20000)
	first := Run(schedule, clean)
	for i := 0; i < 25; i++ {
		again := Run(schedule, clean)
		if first.Delivered != again.Delivered || first.Dropped != again.Dropped ||
			first.Duplicated != again.Duplicated || first.Elections != again.Elections ||
			first.Committed != again.Committed {
			t.Fatalf("run %d diverged:\n  %+v\n  %+v", i, first, again)
		}
	}
}

// Go deliberately randomises map iteration. Any place the simulator walked a
// map instead of a sorted slice would show up here within a few runs.
func TestTracesAreIdenticalAcrossRuns(t *testing.T) {
	schedule := Generate(7, 5, 10000)
	want := Run(schedule, Options{DropPercent: 5, DuplicatePercent: 5, Trace: true}).Trace
	if len(want) == 0 {
		t.Fatal("expected a non-empty trace")
	}
	for i := 0; i < 15; i++ {
		got := Run(schedule, Options{DropPercent: 5, DuplicatePercent: 5, Trace: true}).Trace
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("trace differed on run %d", i)
		}
	}
}

func TestGenerateIsAFunctionOfTheSeed(t *testing.T) {
	a, b := Generate(1234, 5, 20000), Generate(1234, 5, 20000)
	if !reflect.DeepEqual(a, b) {
		t.Error("the same seed produced two different schedules")
	}
	if reflect.DeepEqual(a, Generate(1235, 5, 20000)) {
		t.Error("different seeds produced the same schedule")
	}
}

// The property the shrinker depends on: a message's fate comes from its own
// identity, so removing an unrelated later event leaves earlier history
// untouched. With a stream-based PRNG this fails immediately.
func TestRemovingALaterEventLeavesEarlierHistoryAlone(t *testing.T) {
	schedule := Generate(21, 5, 20000)
	cut := int64(12000)

	var lastIndex int
	for i, f := range schedule.Faults {
		if f.At < cut {
			lastIndex = i
		}
	}
	trimmed := schedule
	trimmed.Faults = append([]Fault(nil), schedule.Faults[:lastIndex+1]...)

	full := schedule
	full.Until = cut
	trimmed.Until = cut

	a := Run(full, Options{DropPercent: 5, DuplicatePercent: 5, Trace: true})
	b := Run(trimmed, Options{DropPercent: 5, DuplicatePercent: 5, Trace: true})
	if !reflect.DeepEqual(a.Trace, b.Trace) {
		t.Error("dropping events scheduled after the cut changed history before it")
	}
}

// -- the protocol itself ---------------------------------------------------

func TestTheProtocolMakesProgress(t *testing.T) {
	r := Run(Generate(3, 5, 20000), clean)
	if r.Failed() {
		t.Fatalf("unexpected violation: %v", r.Violation)
	}
	if r.Committed < 10 {
		t.Errorf("only %d indexes committed; the cluster is barely working", r.Committed)
	}
	if r.Elections == 0 {
		t.Error("no elections at all - the faults are not biting")
	}
}

func TestTheProtocolSurvivesABatchOfSeeds(t *testing.T) {
	for _, nodes := range []int{3, 5} {
		found := Search{Nodes: nodes, Until: 20000, Opt: clean, From: 1, Count: 400}.Hunt()
		if found.Found {
			t.Errorf("%d nodes: safety violation on seed %d: %v",
				nodes, found.Seed, found.Result.Violation)
		}
	}
}

// -- the harness ----------------------------------------------------------

func TestEveryInjectedDefectIsCaught(t *testing.T) {
	for _, r := range Audit(DefaultConfigs, 600, false) {
		if !r.Caught {
			t.Errorf("%s survived %d seeds - the harness cannot see it", r.Name, r.Tried)
			continue
		}
		t.Logf("%-24s %-22s seed %d after %d seeds", r.Name, r.Property, r.Seed, r.Tried)
	}
}

func TestShrinkKeepsTheFailureAndMakesItSmaller(t *testing.T) {
	opt := Options{Bugs: raft.BugBlindCommit, DropPercent: 5, DuplicatePercent: 5}
	schedule := Generate(1, 3, 20000)
	if !Run(schedule, opt).Failed() {
		t.Skip("seed 1 no longer fails for this defect")
	}
	minimal := Shrink(schedule, opt)
	if !Run(minimal, opt).Failed() {
		t.Fatal("the shrunk schedule no longer reproduces the failure")
	}
	if len(minimal.Faults) >= len(schedule.Faults) {
		t.Errorf("shrinking removed nothing: %d events in, %d out",
			len(schedule.Faults), len(minimal.Faults))
	}
	if minimal.Until > schedule.Until {
		t.Error("shrinking should not lengthen the run")
	}
	t.Logf("%d events over %d ms reduced to %d events over %d ms",
		len(schedule.Faults), schedule.Until, len(minimal.Faults), minimal.Until)
}

func TestShrinkLeavesAPassingScheduleAlone(t *testing.T) {
	schedule := Generate(3, 5, 20000)
	if Run(schedule, clean).Failed() {
		t.Skip("seed 3 fails, so this test has nothing to say")
	}
	if got := Shrink(schedule, clean); !reflect.DeepEqual(got, schedule) {
		t.Error("a schedule that does not fail should come back untouched")
	}
}

// -- the invariant checker ------------------------------------------------

func TestElectionSafetyFiresOnTwoLeaders(t *testing.T) {
	h := NewHistory()
	nodes := []*raft.Node{raft.NewNode(0, []int{0, 1}, 0), raft.NewNode(1, []int{0, 1}, 0)}
	for _, n := range nodes {
		n.Role, n.CurrentTerm = raft.Leader, 4
	}
	v := h.Check(nodes, 100)
	if v == nil || v.Property != "Election Safety" {
		t.Fatalf("expected an Election Safety violation, got %v", v)
	}
}

func TestCommitBoundFiresWhenCommitOutrunsTheLog(t *testing.T) {
	h := NewHistory()
	n := raft.NewNode(0, []int{0}, 0)
	n.CommitIndex = 5 // but the log is empty
	v := h.Check([]*raft.Node{n}, 100)
	if v == nil || v.Property != "Commit Bound" {
		t.Fatalf("expected a Commit Bound violation, got %v", v)
	}
}

func TestStateMachineSafetyFiresOnDivergentCommits(t *testing.T) {
	h := NewHistory()
	a := raft.NewNode(0, []int{0, 1}, 0)
	a.Log.Append(1, "x")
	a.CommitIndex = 1
	if v := h.Check([]*raft.Node{a}, 10); v != nil {
		t.Fatalf("the first commit should be fine, got %v", v)
	}

	b := raft.NewNode(1, []int{0, 1}, 0)
	b.Log.Append(1, "y") // same index, same term, different command
	b.CommitIndex = 1
	v := h.Check([]*raft.Node{b}, 20)
	if v == nil || v.Property != "State Machine Safety" {
		t.Fatalf("expected a State Machine Safety violation, got %v", v)
	}
}

// A node that is simply behind, holding a different uncommitted entry at an
// index somebody else has committed, is normal and must not be reported.
func TestALaggingNodeIsNotAViolation(t *testing.T) {
	h := NewHistory()
	ahead := raft.NewNode(0, []int{0, 1}, 0)
	ahead.Log.Append(2, "x")
	ahead.CommitIndex = 1

	behind := raft.NewNode(1, []int{0, 1}, 0)
	behind.Log.Append(1, "stale") // different entry, but NOT committed
	behind.CommitIndex = 0

	if v := h.Check([]*raft.Node{ahead, behind}, 10); v != nil {
		t.Fatalf("a lagging node should not be reported: %v", v)
	}
}

func TestLogMatchingFiresOnSameTermDifferentCommand(t *testing.T) {
	h := NewHistory()
	a := raft.NewNode(0, []int{0, 1}, 0)
	a.Log.Append(3, "x")
	b := raft.NewNode(1, []int{0, 1}, 0)
	b.Log.Append(3, "y")
	v := h.Check([]*raft.Node{a, b}, 10)
	if v == nil || v.Property != "Log Matching" {
		t.Fatalf("expected a Log Matching violation, got %v", v)
	}
}
