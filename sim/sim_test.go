package sim

import (
	"flag"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

var seeds = flag.Int64("seeds", 1000, "schedules to simulate")

func TestRandomFailures(t *testing.T) {
	var (
		next  atomic.Int64
		mu    sync.Mutex
		total Stats
		wg    sync.WaitGroup
	)
	for range runtime.NumCPU() {
		wg.Go(func() {
			for seed := next.Add(1); seed <= *seeds && !t.Failed(); seed = next.Add(1) {
				st, err := Run(seed, NoBug)
				if err != nil {
					t.Errorf("seed %d: %v", seed, err)
				}
				mu.Lock()
				total.Add(st)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	t.Logf("%d schedules: %+v", *seeds, total)
	if total.Crashes == 0 || total.Partitions == 0 || total.Snapshots == 0 {
		t.Error("the simulator did not exercise every kind of failure")
	}
}

// Every planted bug must be caught, or the test above means nothing.
func TestPlantedBugsAreCaught(t *testing.T) {
	for _, bug := range Bugs {
		t.Run(string(bug), func(t *testing.T) {
			t.Parallel()
			for seed := int64(1); seed <= 1000; seed++ {
				if _, err := Run(seed, bug); err != nil {
					t.Logf("caught at seed %d: %v", seed, err)
					return
				}
			}
			t.Error("not caught in 1000 schedules")
		})
	}
}

func TestSeedsReplayExactly(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		a, _ := Run(seed, NoBug)
		b, _ := Run(seed, NoBug)
		if a != b {
			t.Fatalf("seed %d ran differently: %+v and %+v", seed, a, b)
		}
	}
}
