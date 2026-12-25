package cluster

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"time"

	"github.com/Momusanjie/raftkv/client"
	"github.com/Momusanjie/raftkv/lincheck"
)

type ChaosReport struct {
	Ops, Unfinished        int
	Kills, Blackouts, Cuts int
	LongestStall           time.Duration
	Converged              bool
	Violation              error
}

// Chaos runs clients against a live cluster while killing and partitioning its
// servers, then checks the recorded history for linearizability.
func Chaos(ctx context.Context, c *Cluster, clients int, length time.Duration, seed int64, logf func(string, ...any)) (ChaosReport, error) {
	var rep ChaosReport
	if err := c.StartAll(); err != nil {
		return rep, err
	}
	startCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := c.WaitForLeader(startCtx); err != nil {
		return rep, err
	}

	var (
		mu      sync.Mutex
		history []lincheck.Op
		wg      sync.WaitGroup
		began   = time.Now()
	)
	// Clients stop starting work at the deadline and get longer to finish it.
	stop, cancelStop := context.WithTimeout(ctx, length)
	defer cancelStop()
	finish, cancelFinish := context.WithTimeout(ctx, length+30*time.Second)
	defer cancelFinish()
	for i := range clients {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(seed + int64(i)*7919))
			// Reading through a second client spreads reads over every server.
			writer, reader := client.New(c.Addrs, i), client.New(c.Addrs, i+1)
			for n := 0; stop.Err() == nil; n++ {
				// A fresh key every few seconds keeps each history easy to check.
				era := int(time.Since(began) / (3 * time.Second))
				op := lincheck.Op{
					Client: i, Key: fmt.Sprintf("key-%d-%d", era, rng.Intn(3)),
					Value: fmt.Sprintf("%d.%d", i, n), Return: lincheck.Pending,
				}
				run(finish, &op, rng, writer, reader, began)
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
			}
		})
	}

	c.injectFaults(stop, rand.New(rand.NewSource(seed)), &rep, logf)
	logf("repairing everything")
	c.Heal()
	if err := c.StartAll(); err != nil {
		return rep, err
	}
	wg.Wait()

	var last int64
	done := make([]int64, 0, len(history))
	for _, op := range history {
		if op.Return == lincheck.Pending {
			rep.Unfinished++
		} else {
			done = append(done, op.Return)
		}
	}
	slices.Sort(done)
	for _, t := range done {
		rep.LongestStall = max(rep.LongestStall, time.Duration(t-last))
		last = t
	}
	rep.Ops = len(history)
	rep.Converged = c.converged(ctx, 15*time.Second)
	rep.Violation = lincheck.Check(history)
	return rep, nil
}

func run(ctx context.Context, op *lincheck.Op, rng *rand.Rand, writer, reader *client.Client, began time.Time) {
	var err error
	switch n := rng.Intn(10); {
	case n < 5:
		op.Kind = "get"
		var got []byte
		op.Call = int64(time.Since(began))
		got, op.Found, err = reader.Get(ctx, op.Key)
		op.Got = string(got)
	case n < 8:
		op.Kind = "put"
		op.Call = int64(time.Since(began))
		err = writer.Put(ctx, op.Key, []byte(op.Value))
	case n < 9:
		op.Kind = "delete"
		op.Call = int64(time.Since(began))
		op.Found, err = writer.Delete(ctx, op.Key)
	default:
		op.Kind = "cas" // create the key only if it is absent
		op.Call = int64(time.Since(began))
		op.OK, err = writer.CAS(ctx, op.Key, nil, op.Value)
	}
	if err == nil {
		op.Return = int64(time.Since(began))
	}
}

func (c *Cluster) injectFaults(ctx context.Context, rng *rand.Rand, rep *ChaosReport, logf func(string, ...any)) {
	pause := func(lo, hi int) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(time.Duration(lo+rng.Intn(hi-lo)) * time.Millisecond):
			return true
		}
	}
	for pause(300, 1200) {
		switch n := rng.Intn(10); {
		case n < 4: // the leader is the most interesting one to lose
			if id := c.Leader(); id != 0 {
				logf("kill -9 server %d (leader)", id)
				c.Kill(id)
				rep.Kills++
			}
		case n < 6:
			id := 1 + rng.Intn(c.Size())
			if c.Up(id) {
				logf("kill -9 server %d", id)
				c.Kill(id)
				rep.Kills++
			}
		case n < 9:
			sides := make([]int, c.Size())
			for i := range sides {
				sides[i] = rng.Intn(2)
			}
			logf("partition the network: %v", sides)
			c.Partition(sides)
			rep.Cuts++
		default:
			logf("kill -9 every server at once")
			c.KillAll()
			rep.Blackouts++
		}
		if !pause(200, 1500) {
			return
		}
		if rng.Intn(3) > 0 {
			c.Heal()
		}
		for id := 1; id <= c.Size(); id++ {
			if err := c.Restart(id); err != nil {
				logf("restart server %d: %v", id, err)
			}
		}
		if !pause(150, 250) { // let restarted servers start listening
			return
		}
		c.ApplyPartition()
	}
}

// converged waits for every server to apply the same log position.
func (c *Cluster) converged(ctx context.Context, limit time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for ctx.Err() == nil {
		all, same := c.Statuses(), true
		for _, st := range all {
			same = same && st != nil && all[0] != nil &&
				st.Applied == all[0].Applied && st.Applied == st.Last && st.Keys == all[0].Keys
		}
		if same {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return false
}
