package sim

// Shrinking a failing run down to something a person can read.
//
// A schedule that triggers a violation usually has a hundred events in it and
// only a handful matter. Shrink repeatedly tries removing events and keeps
// any removal that still fails, which is ordinary delta debugging.
//
// This only works because the network is not driven by a sequential PRNG.
// Each message's delay and fate come from a hash of its own identity, so
// deleting an unrelated crash leaves every surviving message behaving exactly
// as it did. With a stream-based generator the run would reshuffle after the
// first deletion and the search would be chasing a different bug every time.

// Shrink returns the smallest schedule it can find that still fails.
func Shrink(schedule Schedule, opt Options) Schedule {
	if !Run(schedule, opt).Failed() {
		return schedule // nothing to do; it does not fail to begin with
	}
	current := schedule

	// Chunk-wise removal first: clearing half the events at a stroke is far
	// quicker than peeling them off one at a time when most are irrelevant.
	for size := len(current.Faults) / 2; size >= 1; size /= 2 {
		changed := true
		for changed {
			changed = false
			for start := 0; start+size <= len(current.Faults); start += size {
				drop := map[int]bool{}
				for i := start; i < start+size; i++ {
					drop[i] = true
				}
				candidate := current.Without(drop)
				if Run(candidate, opt).Failed() {
					current = candidate
					changed = true
					break
				}
			}
		}
	}

	// Then shorten the run itself, so the trace does not trail off after the
	// interesting part.
	if r := Run(current, opt); r.Failed() {
		lo, hi := r.Violation.At, current.Until
		for lo < hi {
			mid := lo + (hi-lo)/2
			candidate := current
			candidate.Until = mid
			if Run(candidate, opt).Failed() {
				hi = mid
			} else {
				lo = mid + TickMS
			}
		}
		candidate := current
		candidate.Until = hi
		if Run(candidate, opt).Failed() {
			current = candidate
		}
	}
	return current
}
