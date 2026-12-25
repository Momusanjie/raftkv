// Package sim runs a whole cluster, its clients and its failures inside one
// goroutine on virtual time. Everything random comes from the seed, so a
// failing seed replays the same failure every time.
package sim

import (
	"bytes"
	"container/heap"
	"fmt"
	"math/rand"

	"github.com/Momusanjie/raftkv/kv"
	"github.com/Momusanjie/raftkv/lincheck"
	"github.com/Momusanjie/raftkv/raft"
	"github.com/Momusanjie/raftkv/replica"
)

// Bug is a deliberate mistake. A checker that has never caught one proves nothing.
type Bug string

const (
	NoBug       Bug = ""
	SmallQuorum Bug = "small-quorum" // elect and commit without a majority
	SkipFsync   Bug = "skip-fsync"   // acknowledge before data is on disk
	StaleReads  Bug = "stale-reads"  // answer reads from local memory
	NoDedupe    Bug = "no-dedupe"    // retried writes may apply twice
)

var Bugs = []Bug{SmallQuorum, SkipFsync, StaleReads, NoDedupe}

const (
	chaosTicks  = 3000
	settleTicks = 6000
	numClients  = 5
	numKeys     = 3
)

type Stats struct {
	Ops, Crashes, Partitions, Dropped, Snapshots, Leaders int
}

func (s *Stats) Add(o Stats) {
	s.Ops += o.Ops
	s.Crashes += o.Crashes
	s.Partitions += o.Partitions
	s.Dropped += o.Dropped
	s.Snapshots += o.Snapshots
	s.Leaders += o.Leaders
}

type envelope struct {
	due, order int
	msg        raft.Message
}

type queue []envelope

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	return q[i].due < q[j].due || q[i].due == q[j].due && q[i].order < q[j].order
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(envelope)) }
func (q *queue) Pop() any {
	old := *q
	x := old[len(old)-1]
	*q = old[:len(old)-1]
	return x
}

type server struct {
	id      int
	disk    *disk
	rep     *replica.Replica // nil while crashed
	speed   float64          // clocks drift: chance of ticking each round
	side    int              // servers on different sides of a partition cannot talk
	restart int
}

type world struct {
	bug     Bug
	rng     *rand.Rand
	now     int
	order   int
	clock   int64 // strictly increasing, for the history
	net     queue
	servers []*server
	clients []*client
	history []lincheck.Op
	loss    float64
	chaos   bool
	stats   Stats
	err     error

	leaders map[uint64]int        // term -> leader
	applied map[uint64]raft.Entry // index -> the entry every server must apply
}

// Run simulates one seed and returns the first safety violation, if any.
func Run(seed int64, bug Bug) (Stats, error) {
	w := &world{
		bug: bug, rng: rand.New(rand.NewSource(seed)), chaos: true,
		leaders: map[uint64]int{}, applied: map[uint64]raft.Entry{},
	}
	w.loss = w.rng.Float64() * 0.15
	for i := range 3 + 2*w.rng.Intn(2) {
		s := &server{id: i + 1, speed: 0.8 + 0.2*w.rng.Float64()}
		s.disk = &disk{lazy: bug == SkipFsync, fail: func() (bool, bool) {
			return w.chaos && w.rng.Float64() < 0.0005, w.rng.Intn(2) == 0
		}}
		w.servers = append(w.servers, s)
	}
	for _, s := range w.servers {
		w.boot(s)
	}
	for i := range numClients {
		w.clients = append(w.clients, &client{w: w, id: i, rng: rand.New(rand.NewSource(w.rng.Int63()))})
	}

	for w.now < chaosTicks && w.err == nil {
		w.injectFaults()
		w.tick()
	}
	// Repair everything. The cluster must then finish all work and agree.
	w.chaos, w.loss = false, 0
	for _, s := range w.servers {
		s.side = 0
		if s.rep == nil {
			w.boot(s)
		}
	}
	for w.now < chaosTicks+settleTicks && w.err == nil && !w.settled() {
		w.tick()
	}
	if w.err == nil && !w.settled() {
		w.fail("cluster did not recover after all faults were repaired")
	}
	if w.err == nil {
		w.err = lincheck.Check(w.history)
	}
	w.stats.Ops, w.stats.Leaders = len(w.history), len(w.leaders)
	return w.stats, w.err
}

func (w *world) fail(format string, args ...any) {
	if w.err == nil {
		w.err = fmt.Errorf(format, args...)
	}
}

func (w *world) boot(s *server) {
	var peers []int
	for _, p := range w.servers {
		if p.id != s.id {
			peers = append(peers, p.id)
		}
	}
	cfg := raft.Config{
		ID: s.id, Peers: peers, ElectionTicks: 30, HeartbeatTicks: 5,
		Rand: rand.New(rand.NewSource(w.rng.Int63())),
	}
	if w.bug == SmallQuorum {
		cfg.Quorum = len(w.servers) / 2
	}
	opt := replica.Options{
		SnapshotEvery: 40, KeepEntries: 10, StaleReads: w.bug == StaleReads,
		OnApply: func(e raft.Entry) { w.checkApplied(s, e) },
	}
	rep, err := replica.Open(cfg, s.disk, w.sendMessage, opt)
	if err != nil {
		w.fail("server %d: %v", s.id, err)
		return
	}
	s.rep = rep
}

// checkApplied is state machine safety: no two servers apply different entries
// at the same index.
func (w *world) checkApplied(s *server, e raft.Entry) {
	want, ok := w.applied[e.Index]
	if !ok {
		w.applied[e.Index] = e
	} else if want.Term != e.Term || !bytes.Equal(want.Data, e.Data) {
		w.fail("server %d applied a different entry at index %d (term %d, expected term %d)",
			s.id, e.Index, e.Term, want.Term)
	}
}

func (w *world) sendMessage(m raft.Message) {
	copies := 1
	if w.rng.Float64() < w.loss {
		copies = 0
		w.stats.Dropped++
	} else if w.chaos && w.rng.Float64() < 0.03 {
		copies = 2
	}
	for range copies {
		delay := 1 + w.rng.Intn(4)
		if w.chaos && w.rng.Float64() < 0.02 {
			delay += w.rng.Intn(80) // a very late message
		}
		w.order++
		heap.Push(&w.net, envelope{w.now + delay, w.order, m})
	}
}

func (w *world) flush(s *server) {
	if s.rep == nil {
		return
	}
	if err := s.rep.Flush(); err != nil {
		w.crash(s)
		return
	}
	if s.rep.Core.Role() == raft.Leader {
		// Election safety: at most one leader per term.
		term := s.rep.Core.Term()
		if other, ok := w.leaders[term]; ok && other != s.id {
			w.fail("servers %d and %d are both leader in term %d", other, s.id, term)
		}
		w.leaders[term] = s.id
	}
}

func (w *world) crash(s *server) {
	w.stats.Crashes++
	s.rep = nil
	s.restart = w.now + 20 + w.rng.Intn(300)
}

func (w *world) injectFaults() {
	for _, s := range w.servers {
		if s.rep == nil && w.now >= s.restart {
			w.boot(s)
		} else if s.rep != nil && w.rng.Float64() < 0.0008 {
			w.crash(s)
		}
	}
	if w.rng.Float64() < 0.004 {
		if w.rng.Intn(3) == 0 {
			for _, s := range w.servers {
				s.side = 0
			}
		} else {
			w.stats.Partitions++
			for _, s := range w.servers {
				s.side = w.rng.Intn(2)
			}
		}
	}
	if w.rng.Float64() < 0.0002 { // the whole building loses power
		for _, s := range w.servers {
			if s.rep != nil {
				w.crash(s)
			}
		}
	}
}

func (w *world) tick() {
	w.now++
	for _, s := range w.servers {
		if s.rep != nil && w.rng.Float64() < s.speed {
			s.rep.Core.Tick()
		}
	}
	for len(w.net) > 0 && w.net[0].due <= w.now {
		m := heap.Pop(&w.net).(envelope).msg
		from, to := w.servers[m.From-1], w.servers[m.To-1]
		if to.rep == nil || from.side != to.side {
			w.stats.Dropped++
			continue
		}
		to.rep.Core.Step(m)
		if w.rng.Intn(3) > 0 { // otherwise several inputs share one batch
			w.flush(to)
		}
	}
	for _, c := range w.clients {
		c.tick()
	}
	for _, s := range w.servers {
		before := uint64(0)
		if s.rep != nil {
			before = s.rep.SnapshotIndex()
		}
		w.flush(s)
		if s.rep != nil && s.rep.SnapshotIndex() > before {
			w.stats.Snapshots++
		}
	}
}

// settled reports whether every client is finished and every server holds
// exactly the same data.
func (w *world) settled() bool {
	for _, c := range w.clients {
		if c.op != nil {
			return false
		}
	}
	var first []byte
	for i, s := range w.servers {
		if s.rep == nil || s.rep.Applied() != w.servers[0].rep.Applied() ||
			s.rep.Applied() != s.rep.Core.LastIndex() {
			return false
		}
		dump, err := s.rep.Dump()
		if err != nil {
			w.fail("dump: %v", err)
		}
		if i == 0 {
			first = dump
		} else if !bytes.Equal(first, dump) {
			w.fail("servers 1 and %d applied the same log but hold different data", s.id)
		}
	}
	return true
}

// client issues one operation at a time and retries it until it succeeds.
type client struct {
	w       *world
	id      int
	rng     *rand.Rand
	seq     uint64
	op      *lincheck.Op
	cmd     kv.Command
	attempt int
	retryAt int
	target  int
}

func (c *client) tick() {
	if c.op == nil {
		if !c.w.chaos || c.rng.Intn(10) > 0 {
			return
		}
		c.begin()
	}
	if c.w.now >= c.retryAt {
		c.try()
	}
}

func (c *client) begin() {
	c.seq++
	c.cmd = kv.Command{Key: fmt.Sprintf("k%d", c.rng.Intn(numKeys)), Client: fmt.Sprintf("c%d", c.id), Seq: c.seq}
	value := fmt.Sprintf("%d.%d", c.id, c.seq)
	op := &lincheck.Op{Client: c.id, Key: c.cmd.Key}
	switch n := c.rng.Intn(10); {
	case n < 5:
		op.Kind = "get"
	case n < 8:
		op.Kind, op.Value = kv.Put, value
	case n < 9:
		op.Kind = kv.Delete
	default:
		op.Kind, op.Value = kv.CAS, value
		// Guess a recent value, so that some of these match.
		for i := len(c.w.history) - 1; i >= 0; i-- {
			if h := c.w.history[i]; h.Key == op.Key && h.Kind == kv.Put {
				op.Expect = &h.Value
				c.cmd.Expect = []byte(h.Value)
				break
			}
		}
	}
	c.cmd.Op, c.cmd.Value = op.Kind, []byte(op.Value)
	c.w.clock++
	op.Call = c.w.clock
	c.op, c.retryAt = op, c.w.now
}

func (c *client) try() {
	c.attempt++
	c.retryAt = c.w.now + 60
	op, attempt := c.op, c.attempt
	s := c.w.servers[c.target]
	if s.rep == nil {
		c.redirect()
		return
	}
	done := func(res kv.Result, err error) {
		if c.op != op {
			return // an earlier attempt already finished this operation
		}
		if err != nil {
			if attempt == c.attempt {
				c.redirect()
			}
			return
		}
		c.w.clock++
		op.Return = c.w.clock
		op.OK, op.Found, op.Got = res.OK, res.Found, string(res.Value)
		c.w.history = append(c.w.history, *op)
		c.op = nil
	}
	if op.Kind == "get" {
		s.rep.Read(op.Key, done)
		return
	}
	cmd := c.cmd
	if c.w.bug == NoDedupe {
		cmd.Client = ""
	}
	s.rep.Write(cmd, done)
}

func (c *client) redirect() {
	c.target = c.rng.Intn(len(c.w.servers))
	c.retryAt = c.w.now + 1 + c.rng.Intn(10)
}
