package sim

// Deterministic randomness, derived rather than streamed.
//
// The obvious way to randomise a simulation is one PRNG that everything draws
// from in turn. That works until you try to shrink a failing run: delete one
// event and every later draw shifts, so the run you get is not the run you
// were trying to minimise.
//
// So the network here draws nothing from a stream. A message's delay and
// whether it is dropped are a pure function of the seed and that message's
// own identity. Remove an unrelated event and every surviving message keeps
// exactly the behaviour it had, which is what makes the shrinker in
// shrink.go able to work at all.

// splitmix64 is a small, fast finaliser with good avalanche behaviour.
func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// mix folds several values into one well-distributed number.
func mix(values ...uint64) uint64 {
	var h uint64 = 0x243f6a8885a308d3
	for _, v := range values {
		h = splitmix64(h ^ splitmix64(v))
	}
	return h
}

// stream is a plain sequential generator, used only where a stream is the
// right model: generating a schedule up front, before any run exists.
type stream struct{ state uint64 }

func newStream(seed int64) *stream { return &stream{state: uint64(seed)*2 + 1} }

func (s *stream) next() uint64 {
	s.state = splitmix64(s.state)
	return s.state
}

// intn returns a value in [0, n).
func (s *stream) intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(s.next() % uint64(n))
}

// int64n returns a value in [lo, hi].
func (s *stream) int64n(lo, hi int64) int64 {
	if hi <= lo {
		return lo
	}
	return lo + int64(s.next()%uint64(hi-lo+1))
}

// chance reports true with probability percent/100.
func (s *stream) chance(percent int) bool { return s.intn(100) < percent }
