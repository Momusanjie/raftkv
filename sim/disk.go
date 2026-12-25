package sim

import (
	"errors"
	"slices"

	"github.com/Momusanjie/raftkv/raft"
)

var errPowerLoss = errors.New("power loss")

// disk models the one property of a disk that matters here: writes that were
// not synced are gone after a crash.
type disk struct {
	cached, durable raft.State
	lazy            bool // planted bug: claim durability without syncing
	saves           int
	// fail, when set, cuts the power during the next write. It reports whether
	// the write reached the disk first.
	fail func() (crash, persisted bool)
}

func (d *disk) Load() (raft.State, error) {
	d.cached = d.durable
	return d.durable, nil
}

func (d *disk) write(st raft.State) error {
	crash, persisted := d.fail()
	if crash && !persisted {
		return errPowerLoss
	}
	st.Log = slices.Clip(st.Log) // the core keeps appending to its own copy
	d.cached = st
	d.saves++
	if !d.lazy || d.saves%8 == 0 {
		d.durable = st
	}
	if crash {
		return errPowerLoss
	}
	return nil
}

func (d *disk) Reset(st raft.State) error { return d.write(st) }

func (d *disk) Save(hard raft.HardState, entries []raft.Entry) error {
	st := d.cached
	st.Hard = hard
	if len(st.Log) == 0 {
		st.Log = []raft.Entry{{}}
	}
	if len(entries) > 0 {
		keep := entries[0].Index - st.Log[0].Index
		st.Log = append(st.Log[:keep:keep], entries...)
	}
	return d.write(st)
}
