package cluster

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Momusanjie/raftkv/client"
)

type Result struct {
	Name      string
	Clients   int
	PerSecond float64
	P50, P99  time.Duration
}

// Bench measures one kind of operation from many concurrent clients.
func Bench(ctx context.Context, c *Cluster, name string, clients int, length time.Duration,
	op func(ctx context.Context, cl *client.Client, worker, n int) error) (Result, error) {
	var (
		mu   sync.Mutex
		all  []int64
		fail error
		wg   sync.WaitGroup
	)
	leader := max(c.Leader(), 1)
	began := time.Now()
	for w := range clients {
		wg.Go(func() {
			cl := client.New(c.Addrs, leader-1)
			var mine []int64
			for n := 0; time.Since(began) < length; n++ {
				t := time.Now()
				if err := op(ctx, cl, w, n); err != nil {
					mu.Lock()
					fail = err
					mu.Unlock()
					return
				}
				mine = append(mine, int64(time.Since(t)))
			}
			mu.Lock()
			all = append(all, mine...)
			mu.Unlock()
		})
	}
	wg.Wait()
	elapsed := time.Since(began)
	if fail != nil || len(all) == 0 {
		return Result{}, fmt.Errorf("%s: no result: %w", name, fail)
	}
	slices.Sort(all)
	return Result{
		Name: name, Clients: clients, PerSecond: float64(len(all)) / elapsed.Seconds(),
		P50: time.Duration(all[len(all)/2]), P99: time.Duration(all[len(all)*99/100]),
	}, nil
}

// Failover kills the leader and times how long until a write succeeds again.
func Failover(ctx context.Context, c *Cluster, rounds int) (out []time.Duration, err error) {
	for i := range rounds {
		id, err := c.WaitForLeader(ctx)
		if err != nil {
			return nil, err
		}
		cl := client.New(c.Addrs, id%c.Size()) // start at a survivor
		if err := cl.Put(ctx, "failover", []byte("before")); err != nil {
			return nil, err
		}
		c.Kill(id)
		began := time.Now()
		if err := cl.Put(ctx, "failover", fmt.Append(nil, i)); err != nil {
			return nil, err
		}
		out = append(out, time.Since(began))
		if err := c.Restart(id); err != nil {
			return nil, err
		}
		time.Sleep(700 * time.Millisecond)
	}
	slices.Sort(out)
	return out, nil
}
