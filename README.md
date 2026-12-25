# raftkv

A replicated key-value store in Go that keeps every confirmed write when its servers are killed, disconnected or lose power. It is built from scratch on the Raft consensus algorithm, using only the standard library.

The harder half of the project is the evidence: a deterministic simulator, a linearizability checker, and a chaos test that runs `kill -9` on real processes.

## Try it

Needs Go 1.25 or later, on macOS or Linux.

```bash
go build -o bin/raftkv ./cmd/raftkv
./bin/raftkv demo
```

Open http://127.0.0.1:8080 and kill some servers. A client writes the whole time and checks that nothing it was promised goes missing.

## How it is tested

| Test | What it does | Result |
|---|---|---|
| `raftkv sim` | Whole clusters on virtual time, with crashes, lost unsynced writes, partitions, and lost, late and duplicated messages | 100,000 schedules, 67.8M operations, 1.07M crashes, no violations |
| `raftkv chaos` | Real processes, disks and sockets, with `kill -9` and partitions | Histories linearizable, all servers converge |
| `go test ./wal` | Cuts the log at every byte of the last write, and flips a bit in every byte of an earlier one | Torn writes recovered, damage detected |

A checker that never fails proves nothing, so four bugs can be planted on purpose. The simulator catches each one within the first 10 seeds:

```bash
./bin/raftkv sim -bug small-quorum   # elect leaders without a majority
./bin/raftkv sim -bug skip-fsync     # confirm writes before they are on disk
./bin/raftkv sim -bug stale-reads    # answer reads without asking a majority
./bin/raftkv sim -bug no-dedupe      # let a retried write apply twice
```

Every run comes from a seed, so `raftkv sim -seed N` replays a failure exactly.

## Performance

Three servers sharing one Apple M2 laptop, 100-byte values, every write flushed to disk on a majority (`F_FULLFSYNC`):

| Clients | Writes/sec | p50 | p99 | Reads/sec | p50 | p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 125 | 8.0 ms | 13.9 ms | 5,012 | 0.18 ms | 0.41 ms |
| 16 | 554 | 29.9 ms | 38.1 ms | 31,347 | 0.47 ms | 1.04 ms |
| 64 | 2,128 | 30.3 ms | 41.3 ms | 67,622 | 0.85 ms | 2.32 ms |
| 256 | 7,674 | 32.2 ms | 72.7 ms | 89,490 | 2.42 ms | 9.65 ms |

Disk flushes limit writes. Batching lets one flush cover many of them, so 256 clients get 61 times the throughput of one. After `kill -9` on the leader, writes resume in 479 ms (median of 15; worst 716 ms).

Reproduce with `raftkv bench -time 3s`.

## How it works

| Package | Job |
|---|---|
| `raft` | The algorithm as a pure state machine: no clock, disk, network or goroutines |
| `replica` | Persist, then send, then apply. Shared by the server and the simulator |
| `wal` | Checksummed log, atomic snapshots, crash repair |
| `kv` | The data, plus client sessions so that retries apply once |
| `server`, `client` | HTTP API, leader redirects, retries |
| `sim`, `lincheck`, `cluster` | Simulator, linearizability checker, process-level chaos |

Decisions worth knowing about:

- **Pure core.** Production and the simulator run the same consensus code, which is what makes the simulation meaningful.
- **Reads skip the log.** The leader confirms with a majority that it still leads, then answers from memory (ReadIndex). Reads are linearizable and need no disk flush.
- **Pre-vote and quorum checks.** A server returning from a partition cannot depose a healthy leader, and a leader cut off from the majority steps down.
- **Refuse to guess.** A half-finished last write is dropped, because it was never confirmed. Damage to anything earlier stops the server.

## API

```bash
curl -L -X PUT  localhost:7001/kv/name -d 'Ada'
curl -L         localhost:7001/kv/name
curl -L -X POST localhost:7001/cas/name -d '{"expect":"Ada","value":"Grace"}'
curl -L -X DELETE localhost:7001/kv/name
```

Start one server with `./bin/raftkv serve`, or pass the same `-peers 1=host:port,2=host:port,3=host:port` to each server of a cluster.

## Limits

- No authentication or encryption. Run it on a trusted network only.
- Membership is fixed at startup.
- Data must fit in memory, and taking a snapshot briefly pauses the server.
- Client sessions are never expired.
- If damage hits the length field of a log record, it can look like a torn write.
- The benchmark runs on one machine, so it excludes real network latency.

## References

- Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm* (2014)
- Ongaro, *Consensus: Bridging Theory and Practice* (2014)
- Lowe, *Testing for Linearizability* (2017)
