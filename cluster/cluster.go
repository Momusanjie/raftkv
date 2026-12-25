// Package cluster starts, kills and partitions real server processes.
package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Momusanjie/raftkv/server"
)

type Cluster struct {
	Dir   string
	Addrs []string // Addrs[i] belongs to server i+1
	args  []string
	http  *http.Client

	mu    sync.Mutex
	procs []*exec.Cmd // nil while down
	sides []int
}

// Start launches n servers, each its own process running this same binary.
func Start(n int, dir string, args ...string) (*Cluster, error) {
	if n < 1 || n > 9 {
		return nil, errors.New("cluster size must be 1 to 9")
	}
	c := &Cluster{
		Dir: dir, args: args, procs: make([]*exec.Cmd, n), sides: make([]int, n),
		http: &http.Client{Timeout: 300 * time.Millisecond},
	}
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		defer ln.Close() // held until all ports are chosen, so they are distinct
		c.Addrs = append(c.Addrs, ln.Addr().String())
	}
	return c, nil
}

func (c *Cluster) Size() int { return len(c.Addrs) }

func (c *Cluster) Up(id int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.procs[id-1] != nil
}

func (c *Cluster) Restart(id int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.procs[id-1] != nil {
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	var peers []string
	for i, a := range c.Addrs {
		peers = append(peers, fmt.Sprintf("%d=%s", i+1, a))
	}
	logs, err := os.OpenFile(filepath.Join(c.Dir, fmt.Sprintf("server%d.log", id)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer logs.Close()
	args := append([]string{"serve", "-id", strconv.Itoa(id), "-peers", strings.Join(peers, ","),
		"-dir", filepath.Join(c.Dir, strconv.Itoa(id)), "-allow-faults"}, c.args...)
	cmd := exec.Command(exe, args...)
	cmd.Stdout, cmd.Stderr = logs, logs
	if err := cmd.Start(); err != nil {
		return err
	}
	c.procs[id-1] = cmd
	return nil
}

// Kill is kill -9: the process gets no chance to clean up.
func (c *Cluster) Kill(id int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p := c.procs[id-1]; p != nil {
		p.Process.Kill()
		p.Wait()
		c.procs[id-1] = nil
	}
}

func (c *Cluster) StartAll() error {
	for id := 1; id <= c.Size(); id++ {
		if err := c.Restart(id); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cluster) KillAll() {
	for id := 1; id <= c.Size(); id++ {
		c.Kill(id)
	}
}

// Partition puts each server on a side. Servers on different sides cannot talk.
func (c *Cluster) Partition(sides []int) {
	c.mu.Lock()
	copy(c.sides, sides)
	c.mu.Unlock()
	c.ApplyPartition()
}

func (c *Cluster) Heal() { c.Partition(make([]int, c.Size())) }

// ApplyPartition re-sends the current partition, since a restarted server
// starts out connected to everyone.
func (c *Cluster) ApplyPartition() {
	c.mu.Lock()
	sides := append([]int(nil), c.sides...)
	c.mu.Unlock()
	var wg sync.WaitGroup
	for i, addr := range c.Addrs {
		var cut []string
		for j := range sides {
			if sides[i] != sides[j] {
				cut = append(cut, strconv.Itoa(j+1))
			}
		}
		wg.Go(func() {
			resp, err := c.http.Post("http://"+addr+"/fault?cut="+strings.Join(cut, ","), "", nil)
			if err == nil {
				resp.Body.Close()
			}
		})
	}
	wg.Wait()
}

// Status returns nil for a server that is down or not answering.
func (c *Cluster) Status(id int) *server.Status {
	resp, err := c.http.Get("http://" + c.Addrs[id-1] + "/status")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var st server.Status
	if json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&st) != nil {
		return nil
	}
	return &st
}

func (c *Cluster) Statuses() []*server.Status {
	out := make([]*server.Status, c.Size())
	var wg sync.WaitGroup
	for i := range out {
		wg.Go(func() { out[i] = c.Status(i + 1) })
	}
	wg.Wait()
	return out
}

// Leader returns the leader with the highest term, or 0.
func (c *Cluster) Leader() int {
	leader, term := 0, uint64(0)
	for _, st := range c.Statuses() {
		if st != nil && st.Role == "leader" && st.Term > term {
			leader, term = st.ID, st.Term
		}
	}
	return leader
}

func (c *Cluster) WaitForLeader(ctx context.Context) (int, error) {
	for {
		if id := c.Leader(); id != 0 {
			return id, nil
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("no leader elected (logs in %s): %w", c.Dir, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}
