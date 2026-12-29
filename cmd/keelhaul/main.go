// Command keelhaul drags a replicated log under the keel and sees what
// falls off.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/isharmamudit/keelhaul/raft"
	"github.com/isharmamudit/keelhaul/sim"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		run(os.Args[2:])
	case "search":
		search(os.Args[2:])
	case "audit":
		audit(os.Args[2:])
	case "shrink":
		shrink(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "keelhaul: unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Print(`keelhaul - deterministic fault injection for a replicated log

  keelhaul run      replay one seed and describe what happened
  keelhaul search   run many seeds looking for a safety violation
  keelhaul audit    break the protocol on purpose, check the harness notices
  keelhaul shrink   reduce a failing seed to the fewest events that still fail

Every command takes -nodes, -until and -seed. Runs are fully deterministic:
the same arguments always produce the same history.
`)
}

func common(fs *flag.FlagSet) (*int, *int64, *int, *int, *string) {
	nodes := fs.Int("nodes", 5, "cluster size")
	until := fs.Int64("until", 20000, "virtual milliseconds to simulate")
	drop := fs.Int("drop", 5, "percent of messages the network discards")
	dup := fs.Int("duplicate", 5, "percent of messages delivered twice")
	bug := fs.String("bug", "", "inject a named defect (see `keelhaul audit`)")
	return nodes, until, drop, dup, bug
}

func lookupBug(name string) (raft.Bug, error) {
	if name == "" {
		return raft.BugNone, nil
	}
	for _, b := range raft.AllBugs {
		if b.Name == name {
			return b.Bug, nil
		}
	}
	names := make([]string, len(raft.AllBugs))
	for i, b := range raft.AllBugs {
		names[i] = b.Name
	}
	return 0, fmt.Errorf("unknown bug %q; known: %s", name, strings.Join(names, ", "))
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "keelhaul:", err)
	os.Exit(1)
}

func run(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	nodes, until, drop, dup, bugName := common(fs)
	seed := fs.Int64("seed", 1, "schedule seed")
	trace := fs.Bool("trace", false, "print every event as it happens")
	fs.Parse(args)

	bug, err := lookupBug(*bugName)
	if err != nil {
		fail(err)
	}
	schedule := sim.Generate(*seed, *nodes, *until)
	r := sim.Run(schedule, sim.Options{
		Bugs: bug, DropPercent: *drop, DuplicatePercent: *dup, Trace: *trace,
	})

	fmt.Printf("seed %d, %d nodes, %d ms simulated\n", *seed, *nodes, r.Elapsed)
	if *bugName != "" {
		fmt.Printf("injected defect: %s\n", *bugName)
	}
	fmt.Printf("  %d events, %d messages delivered, %d dropped, %d duplicated\n",
		len(schedule.Faults), r.Delivered, r.Dropped, r.Duplicated)
	fmt.Printf("  %d elections, %d log indexes committed\n", r.Elections, r.Committed)
	if *trace {
		fmt.Println()
		for _, line := range r.Trace {
			fmt.Println("  " + line)
		}
	}
	fmt.Println()
	if r.Failed() {
		fmt.Printf("  VIOLATION  %s\n", r.Violation.Error())
		os.Exit(1)
	}
	fmt.Println("  every safety property held")
}

func search(args []string) {
	fs := flag.NewFlagSet("search", flag.ExitOnError)
	nodes, until, drop, dup, bugName := common(fs)
	from := fs.Int64("from", 1, "first seed")
	count := fs.Int("seeds", 1000, "how many seeds to try")
	fs.Parse(args)

	bug, err := lookupBug(*bugName)
	if err != nil {
		fail(err)
	}
	started := time.Now()
	result := sim.Search{
		Nodes: *nodes, Until: *until, From: *from, Count: *count,
		Opt: sim.Options{Bugs: bug, DropPercent: *drop, DuplicatePercent: *dup},
	}.Hunt()
	elapsed := time.Since(started)

	simulated := time.Duration(result.Tried) * time.Duration(*until) * time.Millisecond
	fmt.Printf("%d seeds, %d nodes, %s of simulated cluster time in %s\n",
		result.Tried, *nodes, simulated.Round(time.Second), elapsed.Round(time.Millisecond))
	fmt.Printf("  %d log indexes committed, %d elections\n", result.Committed, result.Elections)
	if !result.Found {
		fmt.Println("\n  no safety violation found")
		return
	}
	fmt.Printf("\n  VIOLATION on seed %d\n  %s\n", result.Seed, result.Result.Violation.Error())
	fmt.Printf("\n  reproduce with: keelhaul run -seed %d -nodes %d -until %d%s\n",
		result.Seed, *nodes, *until, bugFlag(*bugName))
	os.Exit(1)
}

func bugFlag(name string) string {
	if name == "" {
		return ""
	}
	return " -bug " + name
}

func shrink(args []string) {
	fs := flag.NewFlagSet("shrink", flag.ExitOnError)
	nodes, until, drop, dup, bugName := common(fs)
	seed := fs.Int64("seed", 1, "the failing seed to minimise")
	fs.Parse(args)

	bug, err := lookupBug(*bugName)
	if err != nil {
		fail(err)
	}
	opt := sim.Options{Bugs: bug, DropPercent: *drop, DuplicatePercent: *dup}
	schedule := sim.Generate(*seed, *nodes, *until)
	if !sim.Run(schedule, opt).Failed() {
		fmt.Printf("seed %d does not fail, so there is nothing to shrink\n", *seed)
		return
	}
	started := time.Now()
	minimal := sim.Shrink(schedule, opt)
	elapsed := time.Since(started)
	r := sim.Run(minimal, opt)

	fmt.Printf("seed %d: %d events over %d ms, reduced to %d events over %d ms in %s\n\n",
		*seed, len(schedule.Faults), schedule.Until,
		len(minimal.Faults), minimal.Until, elapsed.Round(time.Millisecond))
	for _, f := range minimal.Faults {
		fmt.Println("  " + f.String())
	}
	if len(minimal.Faults) == 0 {
		fmt.Println("  (no faults at all - message timing alone is enough)")
	}
	fmt.Println()
	if r.Failed() {
		fmt.Printf("  still fails: %s\n", r.Violation.Error())
	}
}

func audit(args []string) {
	fs := flag.NewFlagSet("audit", flag.ExitOnError)
	seeds := fs.Int("seeds", 3000, "seeds to try per configuration")
	noShrink := fs.Bool("no-shrink", false, "skip minimising the failing schedules")
	fs.Parse(args)

	fmt.Printf("breaking the protocol %d ways, up to %d seeds per configuration\n\n",
		len(raft.AllBugs), *seeds)
	started := time.Now()
	reports := sim.Audit(sim.DefaultConfigs, *seeds, !*noShrink)
	elapsed := time.Since(started)

	caught := 0
	for _, r := range reports {
		if !r.Caught {
			fmt.Printf("  MISSED  %-24s survived %d seeds\n", r.Name, r.Tried)
			fmt.Printf("          %s\n\n", r.Note)
			continue
		}
		caught++
		fmt.Printf("  caught  %-24s %s\n", r.Name, r.Property)
		fmt.Printf("          %s\n", r.Note)
		fmt.Printf("          seed %d, %d nodes, found after %d seeds\n", r.Seed, r.Nodes, r.Tried)
		if !*noShrink {
			fmt.Printf("          %d events shrunk to %d\n", r.Original, r.Shrunk)
		}
		fmt.Printf("          %s\n\n", r.Detail)
	}
	fmt.Printf("%d of %d defects caught in %s\n", caught, len(reports), elapsed.Round(time.Millisecond))
	if caught < len(reports) {
		os.Exit(1)
	}
}
