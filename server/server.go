// Package server runs one replica as a real process: HTTP in front, a WAL
// behind, and one goroutine that owns the replica.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Momusanjie/raftkv/kv"
	"github.com/Momusanjie/raftkv/raft"
	"github.com/Momusanjie/raftkv/replica"
	"github.com/Momusanjie/raftkv/wal"
)

const (
	tickEvery    = 10 * time.Millisecond
	maxValue     = 1 << 20
	maxKey       = 1024
	maxPeerBody  = 1 << 30
	maxDrain     = 1024
	requestLimit = 5 * time.Second
)

type Config struct {
	ID            int
	Addrs         map[int]string // every server's host:port, including this one
	Dir           string
	SnapshotEvery uint64
	Chaos         bool // enable /fault, which cuts links for testing
	StaleReads    bool // planted bug, to show that the checker notices
}

type request struct {
	cmd  kv.Command // Op is empty for a read
	done replica.Done
}

type Status struct {
	ID       int    `json:"id"`
	Role     string `json:"role"`
	Leader   int    `json:"leader"`
	Term     uint64 `json:"term"`
	Commit   uint64 `json:"commit"`
	Applied  uint64 `json:"applied"`
	Last     uint64 `json:"last"`
	Snapshot uint64 `json:"snapshot"`
	Keys     int    `json:"keys"`
	Cut      []int  `json:"cut"`
}

type Server struct {
	cfg    Config
	rep    *replica.Replica
	net    *transport
	inbox  chan raft.Message
	calls  chan request
	status chan chan Status
}

// Run serves until ctx is cancelled or the disk fails.
func Run(ctx context.Context, cfg Config) error {
	addr, ok := cfg.Addrs[cfg.ID]
	if !ok {
		return fmt.Errorf("server %d is not in the peer list", cfg.ID)
	}
	disk, err := wal.Open(cfg.Dir)
	if err != nil {
		return err
	}
	defer disk.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := &Server{
		cfg: cfg, net: newTransport(ctx, cfg.ID, cfg.Addrs),
		inbox: make(chan raft.Message, 4096), calls: make(chan request, 4096),
		status: make(chan chan Status),
	}
	s.rep, err = replica.Open(raft.Config{
		ID: cfg.ID, Peers: s.net.ids(), ElectionTicks: 30, HeartbeatTicks: 5,
		Rand: rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(cfg.ID)<<32)),
	}, disk, s.net.send, replica.Options{
		SnapshotEvery: cfg.SnapshotEvery, KeepEntries: 2000, StaleReads: cfg.StaleReads,
	})
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	web := &http.Server{Handler: s.routes(), ReadHeaderTimeout: 5 * time.Second}
	defer web.Close()
	go web.Serve(ln)
	log.Printf("server %d listening on %s", cfg.ID, addr)
	return s.loop(ctx)
}

// loop is the only goroutine that touches the replica. Draining everything that
// is waiting before each Flush is what makes one fsync cover many writes.
func (s *Server) loop(ctx context.Context) error {
	ticker := time.NewTicker(tickEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.rep.Core.Tick()
		case m := <-s.inbox:
			s.rep.Core.Step(m)
		case c := <-s.calls:
			s.call(c)
		case reply := <-s.status:
			reply <- s.snapshotStatus()
			continue
		}
	drain:
		for range maxDrain {
			select {
			case m := <-s.inbox:
				s.rep.Core.Step(m)
			case c := <-s.calls:
				s.call(c)
			default:
				break drain
			}
		}
		if err := s.rep.Flush(); err != nil {
			return fmt.Errorf("server %d: storage failed, stopping: %w", s.cfg.ID, err)
		}
	}
}

func (s *Server) call(c request) {
	if c.cmd.Op == "" {
		s.rep.Read(c.cmd.Key, c.done)
	} else {
		s.rep.Write(c.cmd, c.done)
	}
}

func (s *Server) snapshotStatus() Status {
	core := s.rep.Core
	return Status{
		ID: s.cfg.ID, Role: core.Role().String(), Leader: core.Leader(), Term: core.Term(),
		Commit: core.Commit(), Applied: s.rep.Applied(), Last: core.LastIndex(),
		Snapshot: s.rep.SnapshotIndex(), Keys: s.rep.Keys(), Cut: s.net.cutList(),
	}
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", s.handleRaft)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /kv/{key...}", s.handleKV)
	mux.HandleFunc("PUT /kv/{key...}", s.handleKV)
	mux.HandleFunc("DELETE /kv/{key...}", s.handleKV)
	mux.HandleFunc("POST /cas/{key...}", s.handleKV)
	if s.cfg.Chaos {
		mux.HandleFunc("POST /fault", s.handleFault)
	}
	return mux
}

func (s *Server) handleRaft(w http.ResponseWriter, r *http.Request) {
	msgs, err := s.net.receive(http.MaxBytesReader(w, r.Body, maxPeerBody))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	for _, m := range msgs {
		select {
		case s.inbox <- m:
		default: // Raft tolerates loss, and blocking here would stall the sender
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	reply := make(chan Status, 1)
	select {
	case s.status <- reply:
		writeJSON(w, http.StatusOK, <-reply)
	case <-r.Context().Done():
	}
}

// handleFault cuts the links to the servers listed in ?cut=2,3 and restores the rest.
func (s *Server) handleFault(w http.ResponseWriter, r *http.Request) {
	cut := map[int]bool{}
	for f := range strings.SplitSeq(r.URL.Query().Get("cut"), ",") {
		if id, err := strconv.Atoi(f); err == nil {
			cut[id] = true
		}
	}
	s.net.setCut(cut)
	w.WriteHeader(http.StatusNoContent)
}

func parse(w http.ResponseWriter, r *http.Request) (kv.Command, error) {
	c := kv.Command{Key: r.PathValue("key"), Client: r.Header.Get("X-Client")}
	if c.Key == "" || len(c.Key) > maxKey || !utf8.ValidString(c.Key) {
		return c, fmt.Errorf("key must be 1 to %d bytes of UTF-8", maxKey)
	}
	if len(c.Client) > 64 || !utf8.ValidString(c.Client) {
		return c, errors.New("X-Client must be at most 64 bytes of UTF-8")
	}
	if c.Client != "" {
		seq, err := strconv.ParseUint(r.Header.Get("X-Seq"), 10, 64)
		if err != nil {
			return c, errors.New("X-Client needs a numeric X-Seq")
		}
		c.Seq = seq
	}
	var err error
	switch r.Method {
	case http.MethodPut:
		c.Op = kv.Put
		c.Value, err = io.ReadAll(http.MaxBytesReader(w, r.Body, maxValue))
	case http.MethodDelete:
		c.Op = kv.Delete
	case http.MethodPost:
		c.Op = kv.CAS
		var body struct{ Expect, Value *string }
		err = json.NewDecoder(http.MaxBytesReader(w, r.Body, 3*maxValue)).Decode(&body)
		if err == nil && body.Value == nil {
			err = errors.New(`body must be {"expect": string or null, "value": string}`)
		}
		if err == nil {
			c.Value = []byte(*body.Value)
			if body.Expect != nil {
				c.Expect = []byte(*body.Expect)
			}
		}
	}
	return c, err
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	cmd, err := parse(w, r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	type outcome struct {
		res kv.Result
		err error
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestLimit)
	defer cancel()
	out := make(chan outcome, 1)
	select {
	case s.calls <- request{cmd, func(res kv.Result, err error) { out <- outcome{res, err} }}:
	case <-ctx.Done():
		writeError(w, http.StatusServiceUnavailable, errors.New("overloaded"))
		return
	}
	select {
	case o := <-out:
		switch {
		case errors.Is(o.err, replica.ErrNotLeader):
			s.redirect(w, r)
		case o.err != nil:
			writeError(w, http.StatusServiceUnavailable, o.err)
		case r.Method == http.MethodGet && !o.res.Found:
			writeError(w, http.StatusNotFound, errors.New("no such key"))
		case r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Write(o.res.Value)
		case !o.res.OK:
			writeJSON(w, http.StatusConflict, o.res)
		default:
			writeJSON(w, http.StatusOK, o.res)
		}
	case <-ctx.Done():
		writeError(w, http.StatusServiceUnavailable, replica.ErrUnknown)
	}
}

// redirect sends the client to the leader. 307 keeps the method and body.
func (s *Server) redirect(w http.ResponseWriter, r *http.Request) {
	reply := make(chan Status, 1)
	select {
	case s.status <- reply:
	case <-r.Context().Done():
		return
	}
	leader := (<-reply).Leader
	if leader == raft.None || leader == s.cfg.ID {
		writeError(w, http.StatusServiceUnavailable, errors.New("no leader yet"))
		return
	}
	u := url.URL{Scheme: "http", Host: s.cfg.Addrs[leader], Path: r.URL.Path, RawPath: r.URL.RawPath}
	http.Redirect(w, r, u.String(), http.StatusTemporaryRedirect)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}
