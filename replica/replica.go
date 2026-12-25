// Package replica joins the consensus core, the state machine and storage.
// The server and the simulator both run this code, so what the simulator
// breaks is what production runs. It is not safe for concurrent use.
package replica

import (
	"encoding/json"
	"errors"

	"github.com/Momusanjie/raftkv/kv"
	"github.com/Momusanjie/raftkv/raft"
)

var (
	// ErrNotLeader means the request had no effect.
	ErrNotLeader = errors.New("not the leader")
	// ErrUnknown means the write may or may not take effect. Retry it with the
	// same client and sequence number.
	ErrUnknown = errors.New("outcome unknown")
)

type Storage interface {
	Load() (raft.State, error)
	// Save must be durable when it returns.
	Save(raft.HardState, []raft.Entry) error
	// Reset atomically replaces everything, after a snapshot.
	Reset(raft.State) error
}

type Done func(kv.Result, error)

type write struct {
	term uint64
	done Done
}

type read struct {
	key  string
	done Done
}

type Options struct {
	SnapshotEvery uint64 // applied entries between snapshots; 0 disables them
	KeepEntries   uint64
	StaleReads    bool             // planted bug: answer reads without asking a quorum
	OnApply       func(raft.Entry) // test hook
}

type Replica struct {
	Core    *raft.Node
	store   *kv.Store
	disk    Storage
	send    func(raft.Message)
	opt     Options
	applied uint64
	snapped uint64
	term    uint64
	writes  map[uint64]write
	reads   map[uint64]read
	nextID  uint64
}

func Open(cfg raft.Config, disk Storage, send func(raft.Message), opt Options) (*Replica, error) {
	st, err := disk.Load()
	if err != nil {
		return nil, err
	}
	store, err := kv.Restore(st.Snapshot.Data)
	if err != nil {
		return nil, err
	}
	return &Replica{
		Core: raft.New(cfg, st), store: store, disk: disk, send: send, opt: opt,
		applied: st.Snapshot.Index, snapped: st.Snapshot.Index, term: st.Hard.Term,
		writes: map[uint64]write{}, reads: map[uint64]read{},
	}, nil
}

func (r *Replica) Applied() uint64       { return r.applied }
func (r *Replica) SnapshotIndex() uint64 { return r.snapped }
func (r *Replica) Keys() int             { return len(r.store.Data) }
func (r *Replica) Dump() ([]byte, error) { return r.store.Snapshot() }

// Write proposes a command. done runs during a later Flush.
func (r *Replica) Write(c kv.Command, done Done) {
	data, err := json.Marshal(c)
	if err != nil {
		done(kv.Result{}, err)
		return
	}
	index, term, ok := r.Core.Propose(data)
	if !ok {
		done(kv.Result{}, ErrNotLeader)
		return
	}
	if old, ok := r.writes[index]; ok {
		old.done(kv.Result{}, ErrUnknown) // from a term whose entry was overwritten
	}
	r.writes[index] = write{term, done}
}

// Read serves a linearizable read.
func (r *Replica) Read(key string, done Done) {
	if r.opt.StaleReads {
		done(r.store.Get(key), nil)
		return
	}
	r.nextID++
	if !r.Core.ReadIndex(r.nextID) {
		done(kv.Result{}, ErrNotLeader)
		return
	}
	r.reads[r.nextID] = read{key, done}
}

// Flush does all pending work, in the order safety depends on: persist, then
// send, then apply. An error means the disk can no longer be trusted, and the
// process must stop.
func (r *Replica) Flush() error {
	for {
		rd, ok := r.Core.Ready()
		if !ok {
			return nil
		}
		var err error
		if rd.Snapshot != nil {
			err = r.disk.Reset(r.Core.State())
		} else if rd.MustSync {
			err = r.disk.Save(rd.Hard, rd.Entries)
		}
		if err != nil {
			return err
		}
		for _, m := range rd.Messages {
			r.send(m)
		}
		if rd.Snapshot != nil {
			if r.store, err = kv.Restore(rd.Snapshot.Data); err != nil {
				return err
			}
			r.applied, r.snapped = rd.Snapshot.Index, rd.Snapshot.Index
			for i, w := range r.writes {
				if i <= r.applied {
					delete(r.writes, i)
					w.done(kv.Result{}, ErrUnknown)
				}
			}
		}
		for _, e := range rd.Committed {
			r.apply(e)
		}
		for _, rs := range rd.Reads {
			// Everything up to rs.Index was committed, so it was applied above.
			if q, ok := r.reads[rs.ID]; ok {
				delete(r.reads, rs.ID)
				q.done(r.store.Get(q.key), nil)
			}
		}
		if r.Core.Role() != raft.Leader || r.Core.Term() != r.term {
			for id, q := range r.reads {
				delete(r.reads, id)
				q.done(kv.Result{}, ErrNotLeader)
			}
		}
		r.term = r.Core.Term()
		if err := r.maybeSnapshot(); err != nil {
			return err
		}
	}
}

func (r *Replica) apply(e raft.Entry) {
	res := r.store.Apply(e.Data)
	r.applied = e.Index
	if r.opt.OnApply != nil {
		r.opt.OnApply(e)
	}
	if w, ok := r.writes[e.Index]; ok {
		delete(r.writes, e.Index)
		if w.term == e.Term {
			w.done(res, nil)
		} else {
			w.done(kv.Result{}, ErrUnknown)
		}
	}
}

func (r *Replica) maybeSnapshot() error {
	if r.opt.SnapshotEvery == 0 || r.applied-r.snapped < r.opt.SnapshotEvery {
		return nil
	}
	data, err := r.store.Snapshot()
	if err != nil {
		return err
	}
	r.Core.Compact(r.applied, data, r.opt.KeepEntries)
	r.snapped = r.applied
	return r.disk.Reset(r.Core.State())
}
