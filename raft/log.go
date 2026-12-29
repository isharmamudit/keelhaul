package raft

// Entry is one command in the replicated log.
//
// Index is 1-based, matching the Raft paper. Index 0 is a sentinel that
// always exists and always matches, which removes a pile of special cases
// from the consistency check.
type Entry struct {
	Term    uint64
	Index   uint64
	Command string
}

// Log is a node's replicated log. Entries are kept in a slice where
// entries[i] has Index i+1.
type Log struct {
	entries []Entry
}

func (l *Log) Len() uint64 { return uint64(len(l.entries)) }

// LastIndex is the index of the final entry, or 0 for an empty log.
func (l *Log) LastIndex() uint64 { return l.Len() }

// LastTerm is the term of the final entry, or 0 for an empty log.
func (l *Log) LastTerm() uint64 {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

// At returns the entry at a 1-based index. ok is false past the end.
func (l *Log) At(index uint64) (Entry, bool) {
	if index == 0 || index > l.Len() {
		return Entry{}, false
	}
	return l.entries[index-1], true
}

// TermAt gives the term stored at an index. Index 0 is the sentinel and has
// term 0, which lets an empty log match an empty log without a special case.
func (l *Log) TermAt(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	entry, ok := l.At(index)
	if !ok {
		return 0, false
	}
	return entry.Term, true
}

// Matches reports whether this log contains an entry at index with the given
// term - the consistency check an AppendEntries carries in prevLogIndex and
// prevLogTerm.
func (l *Log) Matches(index, term uint64) bool {
	actual, ok := l.TermAt(index)
	return ok && actual == term
}

// Slice returns entries from index (1-based) to the end.
func (l *Log) Slice(from uint64) []Entry {
	if from == 0 {
		from = 1
	}
	if from > l.Len() {
		return nil
	}
	out := make([]Entry, l.Len()-from+1)
	copy(out, l.entries[from-1:])
	return out
}

// Append adds entries to the end, assigning indices.
func (l *Log) Append(term uint64, commands ...string) {
	for _, command := range commands {
		l.entries = append(l.entries, Entry{
			Term:    term,
			Index:   l.Len() + 1,
			Command: command,
		})
	}
}

// TruncateFrom drops the entry at index and everything after it.
func (l *Log) TruncateFrom(index uint64) {
	if index == 0 || index > l.Len() {
		return
	}
	l.entries = l.entries[:index-1]
}

// Entries exposes the log for the invariant checker. The copy is deliberate:
// a checker that can mutate the thing it is checking is worse than no checker.
func (l *Log) Entries() []Entry {
	out := make([]Entry, len(l.entries))
	copy(out, l.entries)
	return out
}
