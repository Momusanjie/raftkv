// Command raftkv runs a server, and the tools that try to break one.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Momusanjie/raftkv/client"
	"github.com/Momusanjie/raftkv/cluster"
	"github.com/Momusanjie/raftkv/server"
	"github.com/Momusanjie/raftkv/sim"
)

const usage = `usage: raftkv <command> [flags]

  demo    start a cluster with a dashboard where you can kill servers
  chaos   kill and partition real processes, then check the history
  sim     run thousands of simulated failure schedules, or replay one
  bench   measure throughput, latency and failover time
  serve   run one server

Run "raftkv <command> -h" for its flags.`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	commands := map[string]func(context.Context, []string) error{
		"demo": demo, "chaos": chaos, "sim": simulate, "bench": bench, "serve": serve,
	}
	run, ok := commands[os.Args[1]]
	if !ok {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[2:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "raftkv:", err)
		os.Exit(1)
	}
}

func serve(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	id := fs.Int("id", 1, "this server's ID")
	peers := fs.String("peers", "1=127.0.0.1:7001", "every server, as id=host:port,...")
	dir := fs.String("dir", "data/1", "where to keep the log and snapshot")
	snap := fs.Uint64("snapshot-every", 20000, "log entries between snapshots")
	faults := fs.Bool("allow-faults", false, "enable POST /fault (testing only)")
	stale := fs.Bool("stale-reads", false, "planted bug: serve reads without a quorum")
	fs.Parse(args)
	addrs := map[int]string{}
	for p := range strings.SplitSeq(*peers, ",") {
		left, addr, ok := strings.Cut(p, "=")
		n, err := strconv.Atoi(left)
		if !ok || err != nil || n < 1 || addr == "" {
			return fmt.Errorf("bad peer %q, want id=host:port", p)
		}
		addrs[n] = addr
	}
	return server.Run(ctx, server.Config{
		ID: *id, Addrs: addrs, Dir: *dir, SnapshotEvery: *snap, Chaos: *faults, StaleReads: *stale,
	})
}

// newCluster keeps its data in a temporary directory that cleanup removes.
func newCluster(n int, args ...string) (*cluster.Cluster, func(), error) {
	dir, err := os.MkdirTemp("", "raftkv-")
	if err != nil {
		return nil, nil, err
	}
	c, err := cluster.Start(n, dir, args...)
	if err != nil {
		os.RemoveAll(dir)
		return nil, nil, err
	}
	return c, func() { c.KillAll(); os.RemoveAll(dir) }, nil
}

func chaos(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	nodes := fs.Int("nodes", 5, "servers")
	clients := fs.Int("clients", 8, "concurrent clients")
	length := fs.Duration("time", 30*time.Second, "how long to inject failures")
	seed := fs.Int64("seed", time.Now().UnixNano(), "seed for the fault schedule")
	stale := fs.Bool("stale-reads", false, "plant a bug that the checker should catch")
	fs.Parse(args)
	flags := []string{"-snapshot-every", "500"}
	if *stale {
		flags = append(flags, "-stale-reads")
	}
	c, cleanup, err := newCluster(*nodes, flags...)
	if err != nil {
		return err
	}
	defer cleanup()
	began := time.Now()
	rep, err := cluster.Chaos(ctx, c, *clients, *length, *seed, func(f string, a ...any) {
		fmt.Printf("%6.1fs  %s\n", time.Since(began).Seconds(), fmt.Sprintf(f, a...))
	})
	if err != nil {
		return err
	}
	fmt.Printf("\noperations      %d (%d never finished)\n", rep.Ops, rep.Unfinished)
	fmt.Printf("failures        %d kills, %d full blackouts, %d partitions\n", rep.Kills, rep.Blackouts, rep.Cuts)
	fmt.Printf("longest stall   %v\n", rep.LongestStall.Round(time.Millisecond))
	fmt.Printf("converged       %v\n", rep.Converged)
	if rep.Violation != nil {
		return fmt.Errorf("NOT linearizable\n%w", rep.Violation)
	}
	fmt.Println("linearizable    true")
	if !rep.Converged {
		return errors.New("servers did not converge")
	}
	return nil
}

func simulate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("sim", flag.ExitOnError)
	runs := fs.Int64("runs", 10000, "schedules to simulate")
	seed := fs.Int64("seed", 0, "replay this one seed")
	bug := fs.String("bug", "", fmt.Sprintf("plant a bug, one of %v", sim.Bugs))
	fs.Parse(args)
	known := *bug == ""
	for _, b := range sim.Bugs {
		known = known || string(b) == *bug
	}
	if !known {
		return fmt.Errorf("unknown bug %q, want one of %v", *bug, sim.Bugs)
	}
	first, last := int64(1), *runs
	if *seed != 0 {
		first, last = *seed, *seed
	}
	var (
		next    atomic.Int64
		mu      sync.Mutex
		total   sim.Stats
		done    int
		failure error
		wg      sync.WaitGroup
	)
	next.Store(first)
	began := time.Now()
	for range runtime.NumCPU() {
		wg.Go(func() {
			for ctx.Err() == nil {
				s := next.Add(1) - 1
				mu.Lock()
				stop := failure != nil
				mu.Unlock()
				if s > last || stop {
					return
				}
				st, err := sim.Run(s, sim.Bug(*bug))
				mu.Lock()
				total.Add(st)
				done++
				if err != nil && failure == nil {
					failure = fmt.Errorf("seed %d: %w", s, err)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	fmt.Printf("%d schedules in %v: %d operations, %d crashes, %d partitions, %d lost messages, %d snapshots\n",
		done, time.Since(began).Round(time.Millisecond), total.Ops, total.Crashes, total.Partitions, total.Dropped, total.Snapshots)
	if failure == nil {
		fmt.Println("no violations")
	}
	return failure
}

func bench(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	nodes := fs.Int("nodes", 3, "servers")
	length := fs.Duration("time", 5*time.Second, "time per measurement")
	fs.Parse(args)
	c, cleanup, err := newCluster(*nodes)
	if err != nil {
		return err
	}
	defer cleanup()
	if err := c.StartAll(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if _, err := c.WaitForLeader(ctx); err != nil {
		return err
	}
	value := []byte(strings.Repeat("x", 100))
	put := func(ctx context.Context, cl *client.Client, w, n int) error {
		return cl.Put(ctx, fmt.Sprintf("bench-%d-%d", w, n%100), value)
	}
	get := func(ctx context.Context, cl *client.Client, w, n int) error {
		_, _, err := cl.Get(ctx, fmt.Sprintf("bench-%d-%d", w, n%100))
		return err
	}
	fmt.Printf("%d servers on this machine, 100-byte values, every write fsynced on a majority\n\n", *nodes)
	fmt.Printf("%-8s %8s %12s %10s %10s\n", "op", "clients", "ops/sec", "p50", "p99")
	for _, clients := range []int{1, 16, 64, 256} {
		for _, k := range []struct {
			name string
			op   func(context.Context, *client.Client, int, int) error
		}{{"write", put}, {"read", get}} {
			r, err := cluster.Bench(ctx, c, k.name, clients, *length, k.op)
			if err != nil {
				return err
			}
			fmt.Printf("%-8s %8d %12.0f %10v %10v\n", r.Name, r.Clients, r.PerSecond,
				r.P50.Round(10*time.Microsecond), r.P99.Round(10*time.Microsecond))
		}
	}
	times, err := cluster.Failover(ctx, c, 15)
	if err != nil {
		return err
	}
	fmt.Printf("\nkill -9 the leader, time to the next successful write (%d runs): median %v, worst %v\n",
		len(times), times[len(times)/2].Round(time.Millisecond), times[len(times)-1].Round(time.Millisecond))
	return nil
}
