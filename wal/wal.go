// Package wal stores Raft state on disk: a checksummed append-only log plus a
// snapshot file. Each frame is one synced batch:
//
//	length uint32 | CRC-32C uint32 | gob payload
package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/Momusanjie/raftkv/raft"
)

// ErrCorrupt means data that had been synced has changed. Dropping it silently
// could lose acknowledged writes, so the server refuses to start.
var ErrCorrupt = errors.New("wal: corrupt")

const headerSize = 8

var table = crc32.MakeTable(crc32.Castagnoli)

type batch struct {
	Base    *raft.Entry // set in the first frame only: the log's sentinel
	Hard    raft.HardState
	Entries []raft.Entry
}

type WAL struct {
	dir  string
	file *os.File
	lock *os.File
}

// Open locks dir, so that two processes can never write the same log.
func Open(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := lockFile(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, fmt.Errorf("wal: %s is in use: %w", dir, err)
	}
	return &WAL{dir: dir, lock: lock}, nil
}

func (w *WAL) Close() error {
	var err error
	if w.file != nil {
		err = w.file.Close()
	}
	return errors.Join(err, w.lock.Close())
}

func (w *WAL) path(name string) string { return filepath.Join(w.dir, name) }

func encode(v any) ([]byte, error) {
	var buf bytes.Buffer
	buf.Write(make([]byte, headerSize))
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	binary.LittleEndian.PutUint32(b, uint32(len(b)-headerSize))
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(b[headerSize:], table))
	return b, nil
}

// decode reads one frame. ok is false if b does not start with an intact one.
func decode(b []byte, v any) (size int, ok bool) {
	if len(b) < headerSize {
		return 0, false
	}
	n := int(binary.LittleEndian.Uint32(b))
	if n == 0 || n > len(b)-headerSize {
		return 0, false
	}
	body := b[headerSize : headerSize+n]
	if crc32.Checksum(body, table) != binary.LittleEndian.Uint32(b[4:]) {
		return headerSize + n, false
	}
	return headerSize + n, gob.NewDecoder(bytes.NewReader(body)).Decode(v) == nil
}

func (w *WAL) Load() (raft.State, error) {
	var st raft.State
	if b, err := os.ReadFile(w.path("snapshot")); err == nil {
		// Snapshots are renamed into place whole, so a bad one is never a torn write.
		if n, ok := decode(b, &st.Snapshot); !ok || n != len(b) {
			return st, fmt.Errorf("%w: snapshot", ErrCorrupt)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return st, err
	}
	b, err := os.ReadFile(w.path("log"))
	if errors.Is(err, os.ErrNotExist) {
		if st.Snapshot.Index > 0 {
			return st, fmt.Errorf("%w: snapshot without a log", ErrCorrupt)
		}
		st.Log = []raft.Entry{{}}
		return st, w.Reset(st)
	} else if err != nil {
		return st, err
	}

	good := 0
	for good < len(b) {
		var rec batch
		n, ok := decode(b[good:], &rec)
		if !ok {
			if good == 0 || n > 0 && good+n < len(b) {
				return st, fmt.Errorf("%w: log at byte %d", ErrCorrupt, good)
			}
			break // the last write was cut short, so it was never acknowledged
		}
		if (rec.Base != nil) != (good == 0) {
			return st, fmt.Errorf("%w: misplaced base at byte %d", ErrCorrupt, good)
		}
		if rec.Base != nil {
			st.Log = []raft.Entry{*rec.Base}
		}
		st.Hard = rec.Hard
		if len(rec.Entries) > 0 {
			at := rec.Entries[0].Index - st.Log[0].Index
			if at < 1 || at > uint64(len(st.Log)) {
				return st, fmt.Errorf("%w: gap in log at byte %d", ErrCorrupt, good)
			}
			st.Log = append(st.Log[:at], rec.Entries...)
		}
		good += n
	}
	if good == 0 {
		return st, fmt.Errorf("%w: empty log", ErrCorrupt)
	}

	// A crash between the two renames in Reset leaves a new snapshot beside an
	// older log. Finish the job if the log does not reach the snapshot.
	snap := st.Snapshot
	base := st.Log[0].Index
	at := snap.Index - base
	if snap.Index < base {
		return st, fmt.Errorf("%w: log starts after the snapshot", ErrCorrupt)
	}
	if at >= uint64(len(st.Log)) || st.Log[at].Term != snap.Term {
		st.Log = []raft.Entry{{Index: snap.Index, Term: snap.Term}}
		return st, w.Reset(st)
	}
	if w.file, err = os.OpenFile(w.path("log"), os.O_RDWR, 0o600); err != nil {
		return st, err
	}
	if err := w.file.Truncate(int64(good)); err != nil {
		return st, err
	}
	if _, err := w.file.Seek(int64(good), 0); err != nil {
		return st, err
	}
	return st, w.file.Sync()
}

// Save appends one batch. On macOS, Go's Sync issues F_FULLFSYNC, which flushes
// the drive's own cache and not only the kernel's.
func (w *WAL) Save(hard raft.HardState, entries []raft.Entry) error {
	b, err := encode(batch{Hard: hard, Entries: entries})
	if err != nil {
		return err
	}
	if _, err := w.file.Write(b); err != nil {
		return err
	}
	return w.file.Sync()
}

// Reset writes the snapshot first and then a fresh log. Load repairs a crash in
// between.
func (w *WAL) Reset(st raft.State) error {
	if st.Snapshot.Index > 0 {
		b, err := encode(st.Snapshot)
		if err != nil {
			return err
		}
		f, err := w.replace("snapshot", b)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	base := st.Log[0]
	b, err := encode(batch{Base: &base, Hard: st.Hard, Entries: st.Log[1:]})
	if err != nil {
		return err
	}
	f, err := w.replace("log", b)
	if err != nil {
		return err
	}
	if w.file != nil {
		w.file.Close()
	}
	w.file = f
	return nil
}

// replace atomically swaps in new contents: write, sync, rename, sync the directory.
func (w *WAL) replace(name string, b []byte) (*os.File, error) {
	tmp := w.path(name + ".tmp")
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = os.Rename(tmp, w.path(name))
	}
	if err == nil {
		err = syncDir(w.dir)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
