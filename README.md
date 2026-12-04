# RaftKV

A key-value store replicated with the **Raft consensus algorithm**, built from the paper (Ongaro & Ousterhout, 2014) in pure Python - no dependencies. Leader election, log replication with consistency checks, majority commit, and a deterministic tick-driven core that makes the whole protocol testable without sleeps or luck.

## Why it exists

Raft is the algorithm behind etcd, Consul and TiKV. Reading the paper is one thing; making elections, replication and catch-up actually work - and proving it with tests that simulate network partitions - is another. This repo is the second thing.

## Quickstart

```bash
pip install -e .
raftkv demo
```

```
leader elected: n2 (term 1)
set x=1 -> 1
set y=2 -> 2
  n1: role=follower term=1 log=2 commit=2 x=1 y=2
  n2: role=leader   term=1 log=2 commit=2 x=1 y=2
  n3: role=follower term=1 log=2 commit=2 x=1 y=2
```

A real 3-node cluster over TCP:

```bash
raftkv node --id n1 --port 7001 --peers n2=localhost:7002,n3=localhost:7003
raftkv node --id n2 --port 7002 --peers n1=localhost:7001,n3=localhost:7003
raftkv node --id n3 --port 7003 --peers n1=localhost:7001,n2=localhost:7002
```

## What is implemented

- **Leader election** - randomized election timeouts, one vote per term, majority wins, log freshness check on votes.
- **Log replication** - AppendEntries with prev-log consistency check, conflict deletion, nextIndex/matchIndex tracking per follower.
- **Commit rule** - an entry commits only when a majority holds it **and** it belongs to the leader's current term (the figure-8 case from the paper).
- **State machine** - applied entries mutate a KV map (`set` / `delete`); followers reject client writes with a redirect to the leader.
- **Failure handling** - partitioned leaders are replaced; a rejoining node catches up via nextIndex backtracking.
- **Two transports** - in-memory hub for deterministic tests, TCP (JSON lines) for real deployment.

## How it's tested

The node core never sleeps: a caller drives `tick()`, so tests control time. The in-memory transport controls the network. That makes the hard cases cheap to test:

```
test_single_leader_elected               one leader, rest followers, all agree who
test_command_replicates_to_majority      a committed write is on a majority
test_all_nodes_converge                  same log, same KV state on every node
test_followers_reject_client_writes      NotLeaderError carries the leader hint
test_new_election_after_leader_partition partitioned leader is replaced, term rises
test_partitioned_node_catches_up         rejoined node converges, commit index matches
test_terms_increase_monotonically        terms only ever go up
```

```bash
pip install -e ".[dev]"
pytest -q    # 7 tests, ~0.02s, fully deterministic
```

Design notes: [docs/design.md](docs/design.md). Build log: [docs/day-plan.md](docs/day-plan.md).

## Roadmap

- [ ] persistence (write term/vote/log to disk, recover on restart)
- [ ] log compaction via snapshots
- [ ] linearizable reads (ReadIndex / leader leases)
- [ ] membership changes
