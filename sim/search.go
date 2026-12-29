package sim

import "github.com/isharmamudit/keelhaul/raft"

// Search runs seeds one after another until it finds one that breaks a
// safety property, or runs out.
type Search struct {
	Nodes  int
	Until  int64
	Opt    Options
	From   int64
	Count  int
	Report func(seed int64, r Result) // optional, called for every seed
}

// SearchResult summarises a hunt.
type SearchResult struct {
	Found     bool
	Seed      int64
	Result    Result
	Tried     int
	Committed int
	Elections int
}

// Hunt looks for a failing seed.
func (s Search) Hunt() SearchResult {
	out := SearchResult{}
	for i := 0; i < s.Count; i++ {
		seed := s.From + int64(i)
		schedule := Generate(seed, s.Nodes, s.Until)
		r := Run(schedule, s.Opt)
		out.Tried++
		out.Committed += r.Committed
		out.Elections += r.Elections
		if s.Report != nil {
			s.Report(seed, r)
		}
		if r.Failed() {
			out.Found = true
			out.Seed = seed
			out.Result = r
			return out
		}
	}
	return out
}

// BugReport is the outcome of testing one deliberately broken protocol.
type BugReport struct {
	Bug      raft.Bug
	Name     string
	Note     string
	Caught   bool
	Nodes    int
	Until    int64
	Seed     int64
	Tried    int // seeds examined across every configuration tried
	Property string
	Detail   string
	Shrunk   int // events left after minimising
	Original int // events in the schedule that first failed
}

// Config is one cluster shape to search in.
type Config struct {
	Nodes int
	Until int64
}

// DefaultConfigs is a ladder, cheapest first. A small cluster reaches
// awkward interleavings with far fewer nodes to coordinate, so it tends to
// find things fastest; a longer run is the fallback for the rare ones.
var DefaultConfigs = []Config{
	{Nodes: 3, Until: 20000},
	{Nodes: 5, Until: 20000},
	{Nodes: 5, Until: 60000},
}

// Audit is the question every fault injector has to answer: would this
// harness actually notice a broken protocol? It breaks the implementation in
// each known way and checks that the invariants catch it.
func Audit(configs []Config, seedsPerConfig int, shrink bool) []BugReport {
	reports := make([]BugReport, 0, len(raft.AllBugs))
	for _, b := range raft.AllBugs {
		// A network that only delays messages hides whole families of
		// bugs. Dropping and duplicating is both realistic and necessary:
		// several of these defects are unreachable without it.
		opt := Options{Bugs: b.Bug, DropPercent: 5, DuplicatePercent: 5}
		report := BugReport{Bug: b.Bug, Name: b.Name, Note: b.Note}

		for _, c := range configs {
			found := Search{
				Nodes: c.Nodes, Until: c.Until, Opt: opt, From: 1, Count: seedsPerConfig,
			}.Hunt()
			report.Tried += found.Tried
			if !found.Found {
				continue
			}
			report.Caught = true
			report.Nodes, report.Until, report.Seed = c.Nodes, c.Until, found.Seed
			report.Property = found.Result.Violation.Property
			report.Detail = found.Result.Violation.Detail
			report.Original = len(found.Result.Schedule.Faults)
			if shrink {
				report.Shrunk = len(Shrink(found.Result.Schedule, opt).Faults)
			}
			break
		}
		reports = append(reports, report)
	}
	return reports
}
