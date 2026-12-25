package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/Momusanjie/raftkv/client"
	"github.com/Momusanjie/raftkv/cluster"
	"github.com/Momusanjie/raftkv/server"
)

//go:embed demo.html
var page []byte

const demoKeys = 500

type demoState struct {
	Servers []demoServer `json:"servers"`
	Acked   int64        `json:"acked"`   // writes the cluster confirmed
	Checked int64        `json:"checked"` // reads compared with what was confirmed
	Lost    int64        `json:"lost"`
	StallMs int64        `json:"stallMs"` // time since the last confirmed write
}

type demoServer struct {
	Up     bool           `json:"up"`
	Status *server.Status `json:"status"`
}

func demo(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	nodes := fs.Int("nodes", 5, "servers")
	port := fs.Int("port", 8080, "dashboard port")
	fs.Parse(args)
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		return err
	}
	c, cleanup, err := newCluster(*nodes, "-snapshot-every", "2000")
	if err != nil {
		return err
	}
	defer cleanup()
	if err := c.StartAll(); err != nil {
		return err
	}
	var acked, checked, lost, lastAck atomic.Int64
	lastAck.Store(time.Now().UnixMilli())
	go workload(ctx, c, &acked, &checked, &lost, &lastAck)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, r *http.Request) {
		st := demoState{
			Acked: acked.Load(), Checked: checked.Load(), Lost: lost.Load(),
			StallMs: time.Now().UnixMilli() - lastAck.Load(),
		}
		for i, s := range c.Statuses() {
			st.Servers = append(st.Servers, demoServer{Up: c.Up(i + 1), Status: s})
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("POST /do/{action}", func(w http.ResponseWriter, r *http.Request) {
		// Other sites cannot send this header, so they cannot press these buttons.
		if r.Header.Get("X-Raftkv") == "" {
			http.Error(w, "missing X-Raftkv header", http.StatusForbidden)
			return
		}
		if err := act(c, r.PathValue("action"), r.URL.Query().Get("id")); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	web := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go web.Serve(ln)
	defer web.Close()
	fmt.Printf("dashboard: http://127.0.0.1:%d   (Ctrl-C to stop)\n", *port)
	<-ctx.Done()
	return nil
}

func act(c *cluster.Cluster, action, idText string) error {
	id, _ := strconv.Atoi(idText)
	if (action == "kill" || action == "restart") && (id < 1 || id > c.Size()) {
		return errors.New("bad server id")
	}
	switch action {
	case "kill":
		c.Kill(id)
	case "restart":
		return c.Restart(id)
	case "killleader":
		if id := c.Leader(); id != 0 {
			c.Kill(id)
		}
	case "blackout":
		c.KillAll()
	case "isolate": // leave the leader with a minority
		sides := make([]int, c.Size())
		if id := c.Leader(); id != 0 {
			sides[id-1] = 1
		}
		c.Partition(sides)
	case "repair":
		if err := c.StartAll(); err != nil {
			return err
		}
		time.Sleep(200 * time.Millisecond)
		c.Heal()
	default:
		return errors.New("unknown action")
	}
	return nil
}

// workload writes numbered values without pause and reads each one back later,
// after whatever failures happened in between.
func workload(ctx context.Context, c *cluster.Cluster, acked, checked, lost, lastAck *atomic.Int64) {
	writer, reader := client.New(c.Addrs, 0), client.New(c.Addrs, 1)
	for n := int64(1); ctx.Err() == nil; n++ {
		if writer.Put(ctx, fmt.Sprintf("demo-%d", n%demoKeys), strconv.AppendInt(nil, n, 10)) != nil {
			return
		}
		acked.Store(n)
		lastAck.Store(time.Now().UnixMilli())
		if old := n - demoKeys + 1; old > 0 { // about to be overwritten: check it first
			got, _, err := reader.Get(ctx, fmt.Sprintf("demo-%d", old%demoKeys))
			if err != nil {
				return
			}
			if string(got) != strconv.FormatInt(old, 10) {
				lost.Add(1)
			}
			checked.Add(1)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
