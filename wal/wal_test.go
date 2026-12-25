package wal

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Momusanjie/raftkv/raft"
)

func open(t *testing.T, dir string) (*WAL, raft.State, error) {
	t.Helper()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.Close() })
	st, err := w.Load()
	return w, st, err
}

func ents(term, from, to uint64) (out []raft.Entry) {
	for i := from; i <= to; i++ {
		out = append(out, raft.Entry{Term: term, Index: i, Data: []byte{byte(i), byte(term)}})
	}
	return out
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// fill writes three batches, the last of which overwrites a conflicting tail.
func fill(t *testing.T, dir string) (sizes []int64) {
	w, _, err := open(t, dir)
	must(t, err)
	size := func() {
		fi, err := os.Stat(filepath.Join(dir, "log"))
		must(t, err)
		sizes = append(sizes, fi.Size())
	}
	size()
	must(t, w.Save(raft.HardState{Term: 1, Vote: 2}, ents(1, 1, 5)))
	size()
	must(t, w.Save(raft.HardState{Term: 2, Vote: 3}, ents(2, 4, 6)))
	size()
	must(t, w.Close())
	return sizes
}

func TestReopen(t *testing.T) {
	dir := t.TempDir()
	fill(t, dir)
	_, st, err := open(t, dir)
	must(t, err)
	if st.Hard != (raft.HardState{Term: 2, Vote: 3}) || len(st.Log) != 7 || st.Log[3].Term != 1 || st.Log[4].Term != 2 {
		t.Fatalf("bad state: %+v", st)
	}
}

// Cutting the file anywhere in the last batch must lose that batch and nothing else.
func TestTornWriteAtEveryByte(t *testing.T) {
	src := t.TempDir()
	sizes := fill(t, src)
	log, err := os.ReadFile(filepath.Join(src, "log"))
	must(t, err)
	for cut := sizes[1]; cut < sizes[2]; cut++ {
		dir := t.TempDir()
		must(t, os.WriteFile(filepath.Join(dir, "log"), log[:cut], 0o600))
		w, st, err := open(t, dir)
		if err != nil || len(st.Log) != 6 || st.Hard.Term != 1 {
			t.Fatalf("cut at %d: err=%v state=%+v", cut, err, st)
		}
		// The log must still be usable afterwards.
		must(t, w.Save(raft.HardState{Term: 3}, ents(3, 6, 6)))
		must(t, w.Close())
		if _, st, err = open(t, dir); err != nil || len(st.Log) != 7 || st.Log[6].Term != 3 {
			t.Fatalf("cut at %d, after append: err=%v state=%+v", cut, err, st)
		}
	}
}

func TestDamageToSyncedDataIsDetected(t *testing.T) {
	src := t.TempDir()
	sizes := fill(t, src)
	log, err := os.ReadFile(filepath.Join(src, "log"))
	must(t, err)
	for at := sizes[0] + headerSize; at < sizes[1]; at++ {
		dir := t.TempDir()
		bad := append([]byte(nil), log...)
		bad[at] ^= 1
		must(t, os.WriteFile(filepath.Join(dir, "log"), bad, 0o600))
		if _, _, err := open(t, dir); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flipped a bit at byte %d: err=%v", at, err)
		}
	}
}

func TestCrashBetweenSnapshotAndLog(t *testing.T) {
	for _, tt := range []struct {
		name          string
		index, term   uint64
		first, lastIx uint64
	}{
		{"own snapshot, log covers it", 3, 1, 0, 6},
		{"leader's snapshot, log is behind", 50, 2, 50, 50},
		{"leader's snapshot, log conflicts", 5, 9, 5, 5},
	} {
		dir := t.TempDir()
		fill(t, dir)
		b, err := encode(raft.Snapshot{Index: tt.index, Term: tt.term, Data: []byte("x")})
		must(t, err)
		must(t, os.WriteFile(filepath.Join(dir, "snapshot"), b, 0o600))
		for range 2 { // the repair itself must survive a restart
			w, st, err := open(t, dir)
			must(t, err)
			if st.Log[0].Index != tt.first || st.Log[len(st.Log)-1].Index != tt.lastIx || st.Hard.Term != 2 {
				t.Errorf("%s: %+v", tt.name, st)
			}
			must(t, w.Close())
		}
	}
}

func TestSecondProcessIsLockedOut(t *testing.T) {
	dir := t.TempDir()
	open(t, dir)
	if w, err := Open(dir); err == nil {
		w.Close()
		t.Fatal("opened the same directory twice")
	}
}
