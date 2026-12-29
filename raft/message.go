package raft

// Kind distinguishes the four message types. Raft needs no others.
type Kind uint8

const (
	RequestVote Kind = iota
	RequestVoteReply
	AppendEntries
	AppendEntriesReply
)

func (k Kind) String() string {
	switch k {
	case RequestVote:
		return "RequestVote"
	case RequestVoteReply:
		return "RequestVoteReply"
	case AppendEntries:
		return "AppendEntries"
	case AppendEntriesReply:
		return "AppendEntriesReply"
	}
	return "Unknown"
}

// Message is every RPC and reply in one struct. A single flat type keeps the
// simulator's queue simple and makes a trace trivial to print and replay.
type Message struct {
	Kind Kind
	From int
	To   int
	Term uint64

	// RequestVote
	LastLogIndex uint64
	LastLogTerm  uint64

	// AppendEntries
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64

	// Replies
	Granted bool
	Success bool
	// MatchIndex tells a leader how far this follower's log now agrees,
	// which is more robust than inferring it from what was sent.
	MatchIndex uint64
}
