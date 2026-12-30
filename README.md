# Distributed Cache

A Python prototype of the distributed cache described in [DESIGN.md](DESIGN.md): sharded in-memory
key-value store with TTL and LRU eviction, primary/replica shards with asynchronous replication,
coordinator-driven failover, and a cluster-aware client using consistent hashing.

## Setup

```bash
cd ~/nemo/distributed_cache
uv venv --python 3.10 .venv
VIRTUAL_ENV=$PWD/.venv uv pip install -r requirements.txt
```

## Tests

```bash
.venv/bin/pytest -q
```

125 tests: unit tests (LRU store, TTL, RESP codec, commands, hash ring, coordinator logic with a fake
transport) and integration tests against real asyncio servers on ephemeral ports (replication,
partial/full resync, admin API, client routing/retry, failover and rejoin).

## Run a local cluster

```bash
# 3 shards x (1 primary + 1 replica), data ports 7100-7105, admin ports 8100-8105, coordinator 9100
.venv/bin/python scripts/run_cluster.py start --base-port 7100 --coordinator-port 9100 --heartbeat 0.5
.venv/bin/python scripts/run_cluster.py status
.venv/bin/python scripts/run_cluster.py kill s0n0       # SIGKILL a node (failover demo)
.venv/bin/python scripts/run_cluster.py restart s0n0    # restart it; coordinator demotes it to replica
.venv/bin/python scripts/run_cluster.py stop
```

Defaults: `--shards 3 --replicas 1 --base-port 7000 --coordinator-port 9000 --max-memory 100MB --heartbeat 1.0`.
Process logs and state live in `.cluster/` (git-ignored).

Nodes speak a RESP subset, so `redis-cli -p 7100 SET k v EX 60` works if `redis-cli` is installed
(single-node commands only; cluster routing is done by the client library).

Run components directly:

```bash
.venv/bin/python -m cache.node --id n0 --shard 0 --port 7100 --admin-port 8100 --max-memory 1GB
.venv/bin/python -m cache.node --id n1 --shard 0 --port 7101 --admin-port 8101 --role replica --primary 127.0.0.1:7100
.venv/bin/python -m cache.coordinator --topology topology.json --port 9100
```

## Client library

```python
from cache.client.client import CacheClient

async with CacheClient("http://127.0.0.1:9100", timeout=0.05) as cache:
    await cache.set("user:1", b"alice", ttl=60)     # ttl in seconds (1s .. 30 days)
    await cache.get("user:1")                       # b"alice" or None
    await cache.expire("user:1", 120)
    await cache.ttl("user:1")                       # -2 missing, -1 no TTL, else seconds
    await cache.delete("user:1")
    # cache-aside with request coalescing and +/-10% TTL jitter
    await cache.get_or_load("user:2", load_user_from_db, ttl=300)
```

Options: `read_from_replicas=True` spreads reads across primary + replicas (may be stale),
`pool_size`, `timeout` (per operation), `min_refresh_interval`. Failures after one map refresh + retry
raise `CacheUnavailableError`; applications should treat that as a cache miss.

## Benchmark

```bash
.venv/bin/python bench/benchmark.py --coordinator http://127.0.0.1:9100 --duration 10 --concurrency 50
# failover impact: kill shard 0's primary 3s into the run
.venv/bin/python bench/benchmark.py --coordinator http://127.0.0.1:9100 --duration 8 --timeout 0.05 --kill-at 3 --kill-node s0n0
```

Recorded on this machine (localhost, 3 shards x 2 nodes, 1 benchmark process, 50 concurrent workers,
80% GET / 20% SET, 1 KB values, 10k keys):

| Scenario | Throughput | p50 | p99 | p999 | Errors |
|----------|-----------:|----:|----:|-----:|--------|
| Steady state | 32,124 ops/s | 1.55 ms | 1.61 ms | 2.40 ms | 0 |
| Primary SIGKILLed at t=3s (heartbeat 0.5s x 3 misses) | 28,060 ops/s | 1.58 ms | 3.10 ms | 5.95 ms | only shard 0 keys, during t=3.00-4.21s (1.2s window) |

The single-process Python client is the throughput bottleneck. Per the capacity model in DESIGN.md
§2, production needs ~3.1k RPS per primary, so p99 well under 10 ms with large headroom is the relevant
result; 1 TB / 100k RPS is reached by the 32-shard layout, not by this localhost run.

## Layout

```
cache/
  storage/lru_store.py     LRUStore: OrderedDict LRU, memory budget, lazy + sampled active expiry
  protocol/resp.py         RESP2 encoder / incremental parser
  node/commands.py         SET/GET/DEL/EXPIRE/PEXPIREAT/TTL/PTTL/PING, limits, canonical replication form
  node/replication.py      Backlog (offsets) and ReplicaLink (bounded send queue)
  node/server.py           CacheNode: RESP server, SYNC (partial/full resync), promote/replicaof with epochs
  node/admin.py            FastAPI admin: /health /stats /promote /replicaof
  coordinator/app.py       Coordinator: heartbeats, failover, rejoin/demotion, /cluster map
  client/ring.py           Consistent hash ring (md5, 128 vnodes per shard) -> shard id
  client/client.py         CacheClient: routing, pools, retry + coalesced map refresh, get_or_load
  http.py, cli.py          Embedded uvicorn server, CLI helpers
scripts/run_cluster.py     Local cluster launcher
bench/benchmark.py         Load generator
```

## Design coverage

Implemented as designed: set/get/delete, TTL (absolute expiry, lazy + active sampling), LRU eviction
under a per-node memory budget, size and TTL limits, consistent hashing to shard IDs, primary/replica
shards with async replication, replication backlog with partial resync and full-resync fallback,
replication IDs so diverged old primaries full-resync, bounded replica queues, epoch-checked
promote/replicaof, coordinator failover (highest offset wins), shard `DOWN` handling, demotion of a
returning old primary, client map refresh + single retry, read-from-replicas, request coalescing and
TTL jitter.

Prototype simplifications (see DESIGN.md for the production version):

- **Exact LRU** (`OrderedDict`) instead of sampled approximate LRU (DESIGN.md §3 allows this for small key counts).
- **Single in-process coordinator** instead of etcd/Raft; clients keep working when it is down, but there is no coordinator HA.
- **No write fencing**: a partitioned old primary can accept writes from clients with a stale map until it is demoted (documented trade-off, DESIGN.md §9.2).
- Not implemented: hot-key detection (count-min sketch), client-side L1 cache, multi-AZ placement, Prometheus metrics, background key migration when adding shards.
