// Package raft is the Raft consensus algorithm as a pure state machine.
//
// It has no clock, disk, sockets or goroutines. The caller feeds it ticks and
// messages, then takes a Ready describing what to persist, send and apply.
// Because nothing here is nondeterministic, the same code runs in production
// and inside the seeded simulator.
package raft

// None is the "no server" ID. Real IDs start at 1.
const None = 0

type Role int

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

type Entry struct {
	Term, Index uint64
	Data        []byte // nil for the no-op a new leader writes
}

// HardState must be on disk before any message that depends on it is sent.
type HardState struct {
	Term uint64
	Vote int
}

// Snapshot replaces every log entry up to and including Index.
type Snapshot struct {
	Index, Term uint64
	Data        []byte
}

// State is everything that survives a crash. Log[0] is a sentinel holding the
// index and term just before the first real entry.
type State struct {
	Hard     HardState
	Snapshot Snapshot
	Log      []Entry
}

type MessageType int

const (
	MsgPreVote MessageType = iota
	MsgPreVoteReply
	MsgVote
	MsgVoteReply
	MsgAppend
	MsgAppendReply
	MsgSnapshot
)

type Message struct {
	Type     MessageType
	From, To int
	Term     uint64
	// Votes: the candidate's last entry. Append: the entry before Entries.
	// Append reply: the match index, or on Reject the index to retry from.
	Index, LogTerm uint64
	Entries        []Entry
	Commit         uint64
	Reject         bool
	Seq            uint64 // echoed by append replies
	Snapshot       *Snapshot
}

// ReadState says that read ID may be served once Index has been applied.
type ReadState struct{ ID, Index uint64 }

// Ready is one batch of work. The caller must persist Hard, Entries and
// Snapshot BEFORE it sends Messages or acts on Committed.
type Ready struct {
	Hard      HardState
	MustSync  bool
	Entries   []Entry
	Snapshot  *Snapshot
	Messages  []Message
	Committed []Entry
	Reads     []ReadState
}
