package server

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Momusanjie/raftkv/raft"
)

// transport carries messages between servers as gob over HTTP. Each peer has
// its own queue and sender, so a dead peer cannot slow down the others. When a
// queue is full, messages are dropped: Raft resends whatever matters.
type transport struct {
	id     int
	addrs  map[int]string
	queues map[int]chan raft.Message
	client *http.Client

	mu  sync.RWMutex
	cut map[int]bool
}

func newTransport(ctx context.Context, id int, addrs map[int]string) *transport {
	t := &transport{
		id: id, addrs: addrs, queues: map[int]chan raft.Message{},
		client: &http.Client{Timeout: 5 * time.Second},
	}
	for peer := range addrs {
		if peer != id {
			q := make(chan raft.Message, 1024)
			t.queues[peer] = q
			go t.deliver(ctx, peer, q)
		}
	}
	return t
}

func (t *transport) ids() (out []int) {
	for id := range t.queues {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (t *transport) send(m raft.Message) {
	select {
	case t.queues[m.To] <- m:
	default:
	}
}

func (t *transport) deliver(ctx context.Context, peer int, q chan raft.Message) {
	for {
		var batch []raft.Message
		select {
		case <-ctx.Done():
			return
		case m := <-q:
			batch = append(batch, m)
		}
		for len(q) > 0 && len(batch) < 64 {
			batch = append(batch, <-q)
		}
		if t.isCut(peer) {
			continue
		}
		var buf bytes.Buffer
		if gob.NewEncoder(&buf).Encode(batch) != nil {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+t.addrs[peer]+"/raft", &buf)
		if err != nil {
			continue
		}
		if resp, err := t.client.Do(req); err == nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}
}

func (t *transport) receive(r io.Reader) ([]raft.Message, error) {
	var batch []raft.Message
	if err := gob.NewDecoder(r).Decode(&batch); err != nil {
		return nil, err
	}
	for _, m := range batch {
		if _, known := t.queues[m.From]; !known || m.To != t.id || (m.Type == raft.MsgSnapshot) != (m.Snapshot != nil) {
			return nil, fmt.Errorf("bad message from %d to %d", m.From, m.To)
		}
		if t.isCut(m.From) {
			return nil, nil
		}
	}
	return batch, nil
}

func (t *transport) isCut(peer int) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.cut[peer]
}

func (t *transport) setCut(cut map[int]bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.cut = cut
}

func (t *transport) cutList() []int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := []int{}
	for id := range t.cut {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}
