package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Momusanjie/raftkv/client"
	"github.com/Momusanjie/raftkv/cluster"
)

// The cluster starts servers by running its own binary, which here is the test binary.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		main()
		return
	}
	os.Exit(m.Run())
}

func start(t *testing.T, n int, args ...string) *cluster.Cluster {
	t.Helper()
	c, cleanup, err := newCluster(n, args...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	return c
}

func TestChaos(t *testing.T) {
	t.Parallel()
	rep, err := cluster.Chaos(t.Context(), start(t, 5, "-snapshot-every", "200"), 6, 10*time.Second, 1, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Violation != nil || !rep.Converged || rep.Unfinished > 0 || rep.Ops == 0 {
		t.Fatalf("%+v", rep)
	}
}

func TestChaosCatchesStaleReads(t *testing.T) {
	t.Parallel()
	rep, err := cluster.Chaos(t.Context(), start(t, 5, "-stale-reads"), 6, 5*time.Second, 1, t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Violation == nil {
		t.Fatal("the checker missed a cluster that serves stale reads")
	}
}

func TestDataSurvivesKillingEveryServer(t *testing.T) {
	t.Parallel()
	c := start(t, 3, "-snapshot-every", "20") // so that recovery uses a snapshot too
	if err := c.StartAll(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cl := client.New(c.Addrs, 0)
	for i := range 50 {
		if err := cl.Put(ctx, "k/"+strings.Repeat("x", i), []byte{byte(i), 0xff}); err != nil {
			t.Fatal(err)
		}
	}
	c.KillAll()
	if err := c.StartAll(); err != nil {
		t.Fatal(err)
	}
	for i := range 50 {
		v, found, err := cl.Get(ctx, "k/"+strings.Repeat("x", i))
		if err != nil || !found || string(v) != string([]byte{byte(i), 0xff}) {
			t.Fatalf("key %d: %v found=%v err=%v", i, v, found, err)
		}
	}
}

func TestHTTP(t *testing.T) {
	t.Parallel()
	c := start(t, 3)
	if err := c.StartAll(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := client.New(c.Addrs, 0).Put(ctx, "ready", nil); err != nil {
		t.Fatal(err)
	}
	leader := c.Leader()
	follower := leader%3 + 1
	for _, tt := range []struct {
		method, path, body string
		client, seq        string
		code               int
		want               string
	}{
		{"PUT", "/kv/a", "1", "", "", 200, `"ok":true`}, // a follower redirects to the leader
		{"GET", "/kv/a", "", "", "", 200, "1"},
		{"GET", "/kv/missing", "", "", "", 404, "no such key"},
		{"POST", "/cas/a", `{"expect":"1","value":"2"}`, "", "", 200, `"ok":true`},
		{"POST", "/cas/a", `{"expect":"1","value":"3"}`, "", "", 409, `"ok":false`},
		{"POST", "/cas/a", `{"expect":null,"value":"3"}`, "", "", 409, `"ok":false`},
		{"POST", "/cas/a", `nonsense`, "", "", 400, "error"},
		{"PUT", "/kv/", "1", "", "", 400, "key must be"},
		{"PUT", "/kv/%ff", "1", "", "", 400, "key must be"},
		{"PUT", "/kv/big", strings.Repeat("x", 1<<20+1), "", "", 400, "too large"},
		{"PUT", "/kv/a", "1", "me", "", 400, "X-Seq"},
		{"POST", "/cas/once", `{"expect":null,"value":"v"}`, "me", "1", 200, `"ok":true`},
		{"POST", "/cas/once", `{"expect":null,"value":"v"}`, "me", "1", 200, `"ok":true`}, // a retry
		{"DELETE", "/kv/a", "", "", "", 200, `"found":true`},
		{"GET", "/kv/a", "", "", "", 404, "no such key"},
		{"POST", "/raft", "garbage", "", "", 400, ""},
	} {
		req, err := http.NewRequestWithContext(ctx, tt.method, "http://"+c.Addrs[follower-1]+tt.path, strings.NewReader(tt.body))
		if err != nil {
			t.Fatal(err)
		}
		if tt.client != "" {
			req.Header.Set("X-Client", tt.client)
			req.Header.Set("X-Seq", tt.seq)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", tt.method, tt.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tt.code || !strings.Contains(string(body), tt.want) {
			t.Errorf("%s %s: got %d %s, want %d containing %q", tt.method, tt.path, resp.StatusCode, body, tt.code, tt.want)
		}
	}
}
