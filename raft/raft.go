package raft

import (
	"math/rand"
	"slices"
)

const (
	maxBatchEntries = 1024
	maxBatchBytes   = 1 << 20
)

type Config struct {
	ID             int
	Peers          []int // the other servers
	ElectionTicks  int   // timeouts are drawn from [ElectionTicks, 2*ElectionTicks)
	HeartbeatTicks int
	Rand           *rand.Rand
	Quorum         int // 0 means a majority; tests plant wrong values here
}

// progress is what a leader knows about one follower.
type progress struct {
	match  uint64 // highest entry known to be on its disk
	next   uint64 // next entry to send; advanced optimistically
	acked  uint64 // highest Seq it has answered
	probe  uint64 // rejections of messages up to this Seq are old news
	active bool   // heard from since the last quorum check
}

type pendingRead struct{ id, index, after uint64 }

type Node struct {
	cfg    Config
	quorum int

	// Persistent.
	hard HardState
	log  []Entry // log[0] is the sentinel
	snap Snapshot

	// Volatile.
	role             Role
	leader           int
	commit, applied  uint64
	elapsed, timeout int
	votes            map[int]bool
	peers            map[int]*progress
	seq              uint64
	reads            []pendingRead

	// Waiting for the next Ready.
	msgs      []Message
	saved     HardState
	unstable  uint64 // first index not yet handed out for persisting
	newSnap   bool
	broadcast bool
}

func New(cfg Config, st State) *Node {
	n := &Node{cfg: cfg, hard: st.Hard, saved: st.Hard, log: st.Log, snap: st.Snapshot}
	if len(n.log) == 0 {
		n.log = []Entry{{Index: st.Snapshot.Index, Term: st.Snapshot.Term}}
	}
	n.quorum = cfg.Quorum
	if n.quorum == 0 {
		n.quorum = (len(cfg.Peers)+1)/2 + 1
	}
	n.commit, n.applied = st.Snapshot.Index, st.Snapshot.Index
	n.unstable = n.last() + 1
	n.resetTimer()
	return n
}

func (n *Node) Role() Role         { return n.role }
func (n *Node) Leader() int        { return n.leader }
func (n *Node) Term() uint64       { return n.hard.Term }
func (n *Node) Commit() uint64     { return n.commit }
func (n *Node) FirstIndex() uint64 { return n.base() + 1 }
func (n *Node) LastIndex() uint64  { return n.last() }
func (n *Node) State() State       { return State{n.hard, n.snap, n.log} }

func (n *Node) base() uint64 { return n.log[0].Index }
func (n *Node) last() uint64 { return n.log[len(n.log)-1].Index }

// term reports the term of entry i, if this log still holds it.
func (n *Node) term(i uint64) (uint64, bool) {
	if i < n.base() || i > n.last() {
		return 0, false
	}
	return n.log[i-n.base()].Term, true
}

func (n *Node) slice(from, to uint64) []Entry { // inclusive
	if from > to {
		return nil
	}
	return n.log[from-n.base() : to-n.base()+1 : to-n.base()+1]
}

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand.Intn(n.cfg.ElectionTicks)
}

func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	n.msgs = append(n.msgs, m)
}

// Tick advances the logical clock.
func (n *Node) Tick() {
	n.elapsed++
	if n.role != Leader {
		if n.elapsed >= n.timeout {
			n.campaign(PreCandidate)
		}
		return
	}
	if n.elapsed%n.cfg.HeartbeatTicks == 0 {
		n.broadcast = true
	}
	// A leader that cannot reach a quorum steps down, so clients stop waiting on it.
	if n.elapsed >= n.cfg.ElectionTicks {
		n.elapsed = 0
		reachable := 1
		for _, id := range n.cfg.Peers {
			if n.peers[id].active {
				reachable++
			}
			n.peers[id].active = false
		}
		if reachable < n.quorum {
			n.becomeFollower(n.hard.Term, None)
		}
	}
}

// campaign asks for votes. The pre-vote round changes no terms, so a server
// returning from a partition cannot depose a healthy leader.
func (n *Node) campaign(role Role) {
	n.role, n.leader = role, None
	n.votes = map[int]bool{n.cfg.ID: true}
	n.resetTimer()
	typ, term := MsgPreVote, n.hard.Term+1
	if role == Candidate {
		n.hard = HardState{Term: term, Vote: n.cfg.ID}
		typ = MsgVote
	}
	lastTerm, _ := n.term(n.last())
	for _, id := range n.cfg.Peers {
		n.send(Message{Type: typ, To: id, Term: term, Index: n.last(), LogTerm: lastTerm})
	}
	n.countVotes()
}

func (n *Node) countVotes() {
	if len(n.votes) < n.quorum {
		return
	}
	if n.role == PreCandidate {
		n.campaign(Candidate)
	} else {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role, n.leader = Leader, n.cfg.ID
	n.elapsed, n.reads = 0, nil
	n.peers = map[int]*progress{}
	for _, id := range n.cfg.Peers {
		n.peers[id] = &progress{next: n.last() + 1, active: true}
	}
	// Entries from older terms only commit behind one from this term (paper §5.4.2).
	n.append(nil)
}

func (n *Node) becomeFollower(term uint64, leader int) {
	if term != n.hard.Term {
		n.hard = HardState{Term: term}
	}
	if n.role != Follower {
		n.resetTimer()
	}
	n.role, n.leader, n.reads = Follower, leader, nil
}

func (n *Node) append(data []byte) uint64 {
	n.log = append(n.log, Entry{Term: n.hard.Term, Index: n.last() + 1, Data: data})
	n.broadcast = true
	n.maybeCommit()
	return n.last()
}

// Propose adds a command to the log if this server is the leader.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.role != Leader {
		return 0, 0, false
	}
	return n.append(data), n.hard.Term, true
}

// ReadIndex starts a linearizable read without writing to the log. The read is
// released once a quorum answers a message sent after this call, which proves
// that no newer leader had committed anything when the read arrived (§6.4).
func (n *Node) ReadIndex(id uint64) bool {
	if t, _ := n.term(n.commit); n.role != Leader || t != n.hard.Term {
		return false
	}
	n.reads = append(n.reads, pendingRead{id, n.commit, n.seq})
	n.broadcast = true
	return true
}

func (n *Node) maybeCommit() {
	match := []uint64{n.last()}
	for _, id := range n.cfg.Peers {
		match = append(match, n.peers[id].match)
	}
	slices.Sort(match)
	i := match[len(match)-n.quorum]
	if t, _ := n.term(i); i > n.commit && t == n.hard.Term {
		n.commit = i
	}
}

func (n *Node) replicate(id int) {
	p := n.peers[id]
	n.seq++
	m := Message{To: id, Term: n.hard.Term, Commit: n.commit, Seq: n.seq}
	if p.next <= n.base() {
		snap := n.snap
		m.Type, m.Snapshot = MsgSnapshot, &snap
		p.next = snap.Index + 1
		n.send(m)
		return
	}
	m.Type, m.Index = MsgAppend, p.next-1
	m.LogTerm, _ = n.term(m.Index)
	end, size := p.next, 0
	for end <= n.last() && end-p.next < maxBatchEntries && size < maxBatchBytes {
		size += len(n.log[end-n.base()].Data)
		end++
	}
	m.Entries = n.slice(p.next, end-1)
	p.next = end
	n.send(m)
}

// Step handles a message from another server.
func (n *Node) Step(m Message) {
	if m.Term > n.hard.Term && m.Type != MsgPreVote && (m.Type != MsgPreVoteReply || m.Reject) {
		n.becomeFollower(m.Term, None)
	}
	switch m.Type {
	case MsgPreVote:
		hasLeader := n.role == Leader || n.leader != None && n.elapsed < n.cfg.ElectionTicks
		if m.Term > n.hard.Term && n.upToDate(m) && !hasLeader {
			n.send(Message{Type: MsgPreVoteReply, To: m.From, Term: m.Term})
		} else {
			n.send(Message{Type: MsgPreVoteReply, To: m.From, Term: n.hard.Term, Reject: true})
		}
	case MsgPreVoteReply:
		if n.role == PreCandidate && !m.Reject && m.Term == n.hard.Term+1 {
			n.votes[m.From] = true
			n.countVotes()
		}
	case MsgVote:
		free := n.hard.Vote == None || n.hard.Vote == m.From
		grant := m.Term == n.hard.Term && free && n.upToDate(m)
		if grant {
			n.hard.Vote = m.From
			n.resetTimer()
		}
		n.send(Message{Type: MsgVoteReply, To: m.From, Term: n.hard.Term, Reject: !grant})
	case MsgVoteReply:
		if n.role == Candidate && !m.Reject && m.Term == n.hard.Term {
			n.votes[m.From] = true
			n.countVotes()
		}
	case MsgAppend, MsgSnapshot:
		reply := Message{Type: MsgAppendReply, To: m.From, Seq: m.Seq, Reject: true}
		if m.Term == n.hard.Term {
			n.becomeFollower(m.Term, m.From)
			n.resetTimer()
			if m.Type == MsgAppend {
				reply.Index, reply.Reject = n.handleAppend(m)
			} else {
				reply.Index, reply.Reject = n.handleSnapshot(*m.Snapshot), false
			}
		}
		reply.Term = n.hard.Term
		n.send(reply)
	case MsgAppendReply:
		if n.role == Leader && m.Term == n.hard.Term {
			n.handleAppendReply(m)
		}
	}
}

// upToDate reports whether the candidate's log is at least as complete as ours.
func (n *Node) upToDate(m Message) bool {
	lastTerm, _ := n.term(n.last())
	return m.LogTerm > lastTerm || m.LogTerm == lastTerm && m.Index >= n.last()
}

func (n *Node) handleAppend(m Message) (index uint64, reject bool) {
	// Committed entries already match the leader's and may be compacted here.
	if m.Index < n.commit {
		skip := n.commit - m.Index
		if skip >= uint64(len(m.Entries)) {
			return n.commit, false
		}
		m.Entries = m.Entries[skip:]
		m.Index = n.commit
		m.LogTerm, _ = n.term(n.commit)
	}
	if t, ok := n.term(m.Index); !ok {
		return n.last(), true
	} else if t != m.LogTerm {
		// Skip the whole conflicting term rather than one entry per round trip.
		i := m.Index - 1
		for ; i > n.commit; i-- {
			if before, _ := n.term(i); before != t {
				break
			}
		}
		return i, true
	}
	for i, e := range m.Entries {
		if t, ok := n.term(e.Index); ok && t == e.Term {
			continue // a late, shorter message must not erase newer entries
		}
		// Capping the slice forces a copy on conflict: messages still in flight
		// share the old array.
		keep := e.Index - n.base()
		n.log = append(n.log[:keep:keep], m.Entries[i:]...)
		n.unstable = min(n.unstable, e.Index)
		break
	}
	match := m.Index + uint64(len(m.Entries))
	n.commit = max(n.commit, min(m.Commit, match))
	return match, false
}

func (n *Node) handleSnapshot(s Snapshot) uint64 {
	if s.Index <= n.commit {
		return n.commit
	}
	if t, ok := n.term(s.Index); ok && t == s.Term {
		n.commit = s.Index // we already hold every entry it covers
		return n.commit
	}
	n.snap, n.newSnap = s, true
	n.log = []Entry{{Index: s.Index, Term: s.Term}}
	n.commit, n.applied, n.unstable = s.Index, s.Index, s.Index+1
	return s.Index
}

func (n *Node) handleAppendReply(m Message) {
	p := n.peers[m.From]
	p.active = true
	p.acked = max(p.acked, m.Seq)
	if m.Reject {
		if m.Seq > p.probe {
			p.next = max(p.match+1, min(p.next, m.Index+1))
			p.probe = n.seq
			n.replicate(m.From)
		}
		return
	}
	p.match = max(p.match, m.Index)
	p.next = max(p.next, p.match+1)
	n.maybeCommit()
	if p.next <= n.last() {
		n.replicate(m.From)
	}
}

// Ready returns pending work, or false if there is none. The caller must finish
// the batch before calling any other method.
func (n *Node) Ready() (Ready, bool) {
	if n.broadcast && n.role == Leader {
		for _, id := range n.cfg.Peers {
			n.replicate(id)
		}
	}
	n.broadcast = false
	rd := Ready{
		Hard:      n.hard,
		Entries:   n.slice(n.unstable, n.last()),
		Messages:  n.msgs,
		Committed: n.slice(n.applied+1, n.commit),
		Reads:     n.releaseReads(),
	}
	if n.newSnap {
		snap := n.snap
		rd.Snapshot = &snap
	}
	rd.MustSync = rd.Hard != n.saved || len(rd.Entries) > 0 || rd.Snapshot != nil
	n.msgs, n.newSnap, n.saved = nil, false, n.hard
	n.unstable, n.applied = n.last()+1, n.commit
	return rd, rd.MustSync || len(rd.Messages)+len(rd.Committed)+len(rd.Reads) > 0
}

func (n *Node) releaseReads() (out []ReadState) {
	for len(n.reads) > 0 {
		r, acks := n.reads[0], 1
		for _, id := range n.cfg.Peers {
			if n.peers[id].acked > r.after {
				acks++
			}
		}
		if acks < n.quorum {
			break
		}
		out = append(out, ReadState{r.id, r.index})
		n.reads = n.reads[1:]
	}
	return out
}

// Compact drops entries covered by a snapshot of the state at index, keeping
// the last few so that a slightly slow follower does not need the snapshot.
func (n *Node) Compact(index uint64, data []byte, keep uint64) {
	t, ok := n.term(index)
	if !ok || index > n.applied || index <= n.snap.Index {
		return
	}
	n.snap = Snapshot{Index: index, Term: t, Data: data}
	if index > n.base()+keep {
		n.log = slices.Clone(n.log[index-keep-n.base():])
		n.log[0].Data = nil
	}
}
