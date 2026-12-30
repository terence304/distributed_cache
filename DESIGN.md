# Distributed Cache System Design

## 1. Requirements

### Functional Requirements
1. **Set / Get / Delete** -- Users can set, get, and delete key-value pairs
2. **Expiration (TTL)** -- Users can configure an expiration time per key-value pair
3. **LRU Eviction** -- When memory is full, data is evicted according to the Least Recently Used policy

### Non-Functional Requirements
- **Availability**: Highly available; eventual consistency is acceptable
- **Latency**: < 10ms per operation
- **Scale**: 1 TB of data, 100k requests/second

### Out of Scope
- Persistence / durability guarantees (it is a cache -- the source of truth lives elsewhere)
- Rich data types (lists, sets), transactions, pub/sub
- Strong consistency / linearizable reads

---

## 2. Capacity Estimation

### Traffic
| Metric | Value |
|--------|-------|
| Peak throughput | 100k requests/second |
| Read:write ratio (assumed) | 80:20 → 80k GET/s, 20k SET+DEL/s |
| Avg key size | ~50 B |
| Avg value size | ~1 KB |

### Storage
| Item | Estimate |
|------|----------|
| Raw data | 1 TB |
| Number of entries | 1 TB / ~1 KB ≈ **1 billion keys** |
| Per-entry overhead (hash table slot, LRU pointers, TTL, allocator) | ~100 B → +100 GB; plus fragmentation (~20%) |
| Total memory needed | **~1.3 TB** |
| Usable memory per node (64 GB host, leave headroom for OS, replication buffers, fragmentation) | **~50 GB** |
| Primary shards | 1.3 TB / 50 GB ≈ 26 → **32 shards** (power of 2, room to grow) |
| Replicas | 1 per shard → **64 nodes total** |

### Throughput per Node
| Item | Estimate |
|------|----------|
| Requests per primary | 100k / 32 ≈ **3.1k RPS** (all writes + reads if served by primaries) |
| Single-threaded in-memory node capacity | 50k–100k+ RPS |
| Conclusion | The cluster is **memory-bound, not CPU-bound**; there is >10x headroom on throughput |

### Network
| Direction | Estimate |
|-----------|----------|
| Client → cache | 100k RPS × ~1 KB (writes carry values; reads ~100 B) ≈ 20k × 1 KB + 80k × 0.1 KB ≈ **28 MB/s** |
| Cache → client | 80k reads × ~1 KB ≈ **80 MB/s** |
| Replication | 20k writes/s × ~1 KB ≈ **20 MB/s** across the cluster |
| Per node | ~4 MB/s -- trivial for 10 Gbps NICs |

### Latency Budget (< 10ms)
| Component | Estimate |
|-----------|----------|
| Client-side hashing + routing | < 0.01 ms |
| Network RTT within a data center | ~0.5 ms |
| Server: hash lookup + LRU update | < 0.01 ms (O(1)) |
| Queuing at p99 (node at < 10% CPU) | < 1 ms |
| **Total p99** | **~1–2 ms**, well under 10 ms |

---

## 3. Core Data Structures (Single Node)

### LRU Cache: Hash Map + Doubly Linked List

```
 hash map: key ──► node
                    │
 MRU                ▼                                 LRU
 head ⇄ [k7|v|exp] ⇄ [k3|v|exp] ⇄ [k1|v|exp] ⇄ ... ⇄ tail
          ▲ moved here on GET/SET            evicted from here ▲
```

| Operation | Steps | Complexity |
|-----------|-------|-----------|
| GET | map lookup → if expired: delete, return nil → else move node to head, return value | O(1) |
| SET | upsert in map, move/insert at head, update `used_memory` → while `used_memory > max_memory`: evict tail | O(1) amortized |
| DELETE | map lookup → unlink node → remove from map | O(1) |

Each node tracks `used_memory` (key + value + fixed overhead) and evicts from the tail whenever a write
pushes it over `max_memory`.

### Exact LRU vs. Approximate LRU

| Approach | Memory | Accuracy | Notes |
|----------|--------|----------|-------|
| **Exact LRU** (doubly linked list) | 16 B pointers/entry → **16 GB** for 1B keys | Exact | Every GET writes to the list (pointer churn, cache-unfriendly) |
| **Approximate LRU** (Redis-style) | 3–4 B access clock/entry | Near-exact | On eviction, sample N=5–10 random keys, evict the one with the oldest access time; keep a small pool of best candidates |

**Choice**: Exact LRU is the clearest model and is fine per node. At 1B keys, approximate LRU saves
~12 GB of RAM and avoids writes on reads; we adopt **sampled approximate LRU in production** and keep the
same interface. The functional requirement ("evict according to LRU") is satisfied by both.

### TTL Expiration

Each entry stores an absolute `expire_at_ms` (or none). Two mechanisms, as in Redis:

1. **Lazy (passive) expiration** -- on every access, if `now >= expire_at_ms`, delete and return nil.
   Guarantees correctness: an expired key is never returned.
2. **Active expiration** -- every 100 ms, sample 20 keys from the set of keys with a TTL, delete the
   expired ones, and repeat immediately if > 25% were expired (bounded by a time budget, e.g. 25 ms per
   second). Reclaims memory from keys that are never read again.

| Alternative | Why not |
|-------------|---------|
| Min-heap / timer wheel of all expiries | Extra O(log n) memory + work per write for 1B keys; sampling achieves the same goal probabilistically |
| Lazy only | Expired-but-unread keys leak memory until LRU eventually evicts them |

Expired keys are also natural LRU victims, so the two mechanisms complement each other.

---

## 4. High-Level Architecture

```
                         ┌───────────────────────────────────┐
                         │  Coordinator / Config Service       │
                         │  (etcd / Raft, 3 or 5 nodes)        │
                         │  - cluster map + epoch              │
                         │  - health checks, failover          │
                         └──────▲───────────────────┬─────────┘
               watch / fetch    │                   │ heartbeats (1s)
               cluster map      │                   ▼
┌───────────────────────┐       │     ┌──────────────── Shard 0 ────────────────┐
│ Application server    │───────┘     │  Primary (AZ-a) ──async repl──► Replica (AZ-b) │
│ ┌───────────────────┐ │ ──GET/SET──►└──────────────────────────────────────────┘
│ │ Cache client lib  │ │             ┌──────────────── Shard 1 ────────────────┐
│ │ - consistent hash │ │ ──GET/SET──►│  Primary (AZ-b) ──async repl──► Replica (AZ-c) │
│ │ - cluster map     │ │             └──────────────────────────────────────────┘
│ │ - conn pools      │ │                          ...
│ │ - retry/refresh   │ │             ┌──────────────── Shard 31 ───────────────┐
│ └───────────────────┘ │ ──GET/SET──►│  Primary (AZ-c) ──async repl──► Replica (AZ-a) │
└───────────────────────┘             └──────────────────────────────────────────┘
```

**Key properties**
1. **Sharded** -- 32 shards, each owning a slice of the keyspace (see §7).
2. **Primary/replica per shard** -- one primary accepts writes; one (or more) replica in a different
   availability zone receives an asynchronous replication stream.
3. **Client-side routing** -- the client library hashes the key and talks directly to the owning
   node: **one network hop**, no proxy.
4. **Coordinator is off the data path** -- it only maintains the cluster map and drives failover;
   clients cache the map, so a coordinator outage does not affect GET/SET.

---

## 5. API Design

### Client Library API
```python
cache.set(key: str, value: bytes, ttl_seconds: int | None = None) -> None
cache.get(key: str) -> bytes | None
cache.delete(key: str) -> bool
cache.expire(key: str, ttl_seconds: int) -> bool       # set/update TTL on an existing key
cache.ttl(key: str) -> int                              # -2 missing, -1 no TTL, else seconds left
```

### Wire Protocol (RESP-compatible subset)
| Command | Response | Notes |
|---------|----------|-------|
| `SET key value [EX seconds \| PX ms]` | `+OK` | Overwrite clears any previous TTL unless a new one is given |
| `GET key` | bulk string or nil | Promotes key to MRU |
| `DEL key [key ...]` | integer (number deleted) | |
| `EXPIRE key seconds` | `1` / `0` | `0` if key does not exist |
| `TTL key` | integer | |
| `PING` | `+PONG` | Health check |

Choosing a RESP-compatible protocol lets existing tooling (`redis-cli`, client libraries) work against
the cache.

### Limits
| Limit | Value |
|-------|-------|
| Max key size | 512 B |
| Max value size | 1 MB (larger objects belong in blob storage) |
| TTL range | 1 s – 30 days, or none |

### Admin / Control API (HTTP, internal)
| Endpoint | Purpose |
|----------|---------|
| `GET /health` | Role, shard, replication offset, epoch |
| `GET /stats` | Keys, used memory, hit/miss, evictions, expirations, ops/s |
| `POST /promote` | Coordinator promotes a replica to primary |
| `POST /replicaof` | Coordinator re-points a node to a new primary |
| `GET /cluster` (coordinator) | Cluster map: shards → primary/replicas, epoch |

---

## 6. Data Model

### Cache Entry (in memory)
| Field | Size | Notes |
|-------|------|-------|
| key | ≤ 512 B | bytes |
| value | ≤ 1 MB | bytes, opaque to the cache |
| expire_at_ms | 8 B | absolute Unix ms, 0 = no TTL |
| lru_clock | 4 B | approximate LRU (or prev/next pointers for exact LRU) |
| size | 4 B | for memory accounting |

### Cluster Map (coordinator)
```json
{
  "epoch": 42,
  "shards": [
    { "id": 0, "primary": "10.0.1.11:6379", "replicas": ["10.0.2.11:6379"], "status": "OK" },
    { "id": 1, "primary": "10.0.2.12:6379", "replicas": ["10.0.3.12:6379"], "status": "OK" }
  ]
}
```

### Replication Stream Entry
`(offset, command)` where `command` is in **absolute, idempotent form**, e.g.
`SET k v PXAT 1767225600000` instead of `SET k v EX 60`, so replicas compute the same expiry regardless
of when they apply it.

---

## 7. Data Partitioning

### Options

| Strategy | Rebalance cost on add/remove | Hotspot handling | Notes |
|----------|------------------------------|------------------|-------|
| `hash(key) % N` | ~All keys move | Poor | Unacceptable for a cache (mass cold misses) |
| **Consistent hashing + virtual nodes** | ~1/N keys move | Good with vnodes | Used by Memcached clients, Dynamo, Cassandra |
| **Fixed hash slots** (Redis Cluster: 16384 slots) | Move whole slots | Good; slots can be moved individually | Explicit slot→shard table |

### Chosen: Consistent Hashing with Virtual Nodes (hashing to *shards*, not hosts)

```
            0
       ┌────┴────┐        each shard owns ~128 points on the ring
   s2 ●           ● s0     key → hash(key) → walk clockwise → first point → shard
     ●             ●      shard → current primary (from cluster map)
   s1 ●           ● s2
       └────┬────┘
           2^64
```

- `hash = first 8 bytes of md5/xxhash(key)`; ring of ~128 virtual nodes per shard for even distribution
  (±5–10%).
- The ring maps keys to **shard IDs**, and the cluster map maps shard IDs to hosts. **Failover changes
  a host, not the ring**, so no keys move during failover.
- Adding a shard (scale-out) moves ~1/N of keys; the new shard starts cold and fills on cache misses,
  or keys can be migrated in the background.

### Hot Keys
- **Detection**: per-node top-K counters (count-min sketch) exported via `/stats`.
- **Mitigation**: serve hot keys from replicas (`read_from_replicas`), add a short-lived
  **client-side L1 cache** (e.g. 1–5 s) for read-hot keys, or replicate a hot key under suffixed
  names (`key#1..#k`) and pick one at random on read.

---

## 8. Detailed Component Design

### 8.1 Write Flow (SET / DEL / EXPIRE)

```
Client                     Primary (shard s)                    Replica
  │ hash(k) → s → primary     │                                     │
  │──── SET k v EX 60 ───────►│                                     │
  │                           │ expire_at = now + 60s               │
  │                           │ upsert into LRU (MRU), evict if full│
  │                           │ backlog.append(SET k v PXAT …)      │
  │◄─────────── +OK ──────────│                                     │
  │                           │──── async: SET k v PXAT … ────────►│ apply, offset++
```

- The primary acknowledges **before** replication completes (asynchronous): lowest latency, highest
  availability. Accepted cost: writes acknowledged in the last few milliseconds before a primary crash
  can be lost -- acceptable for a cache with eventual consistency.

### 8.2 Read Flow (GET)

- Default: read from the shard primary (read-your-writes for a single client in normal operation).
- Optional `read_from_replicas`: spread reads across primary + replicas; reads may be slightly stale.
- On miss, the **application** loads from the source of truth and calls `SET` (cache-aside). The cache
  does not talk to the database.

### 8.3 Replication

- **Replication backlog** on each primary: fixed-size ring buffer of `(offset, command)`.
- Replica connects and sends `SYNC <last_offset>`:
  - Offset still in backlog → **partial resync**: stream only the missing commands.
  - Otherwise → **full resync**: primary streams a snapshot of live keys (as `SET … PXAT …`) then
    continues with the live stream.
- Slow replica protection: bounded per-replica output buffer; on overflow the replica is
  disconnected and must resync, so a slow replica can never stall the primary.
- **Evictions are not replicated.** Each node runs LRU on its own memory. Replicas use the same
  `max_memory`, so they evict similarly; a key evicted on the primary may survive briefly on a replica
  (eventual consistency). Expirations need no replication because TTLs are absolute timestamps.

### 8.4 Eviction

```
on write(entry):
    if entry.size > max_memory: reject ("value too large")
    insert/update entry
    while used_memory > max_memory:
        victim = lru_tail()            # or best of N sampled candidates (approximate LRU)
        delete(victim); evictions += 1
```

Eviction happens synchronously on the write path, so memory never exceeds the budget. Expired keys are
preferred victims when found during sampling.

### 8.5 Client Library

- Holds the cluster map (fetched at startup, refreshed on watch notification or on error).
- Connection pool per node (persistent TCP, pipelining for batch operations).
- Per-operation timeout (e.g. 50 ms) -- far below the 10 ms p99 target in normal operation, but bounds
  tail latency during failures.
- On connection error, timeout, or `-READONLY` (wrote to a demoted node): refresh map, retry once, then
  surface `CacheUnavailable` -- the application treats it as a cache miss and goes to the source of
  truth.

---

## 9. High Availability

### 9.1 Failure Detection and Failover

```
Coordinator                Primary s1 (dead)        Replica s1         Client
    │── /health ──► ✗ (miss 1, 2, 3 ~3s)                │                 │
    │── read offsets ──────────────────────────────────►│                 │
    │── POST /promote (epoch 43) ──────────────────────►│ now primary     │
    │   cluster map: s1.primary = replica, epoch = 43   │                 │
    │                                                    │   ◄── SET (fails on old primary)
    │◄──────────────────────── GET /cluster ─────────────────────────────│
    │                                                    │◄── retry SET ──│
```

1. The coordinator heartbeats every node every 1 s; **3 consecutive misses** (≈3 s) marks a primary dead.
2. It promotes the replica with the **highest replication offset** (least data loss), re-points any
   other replicas of that shard to it, and increments the **epoch**.
3. Clients learn the new map through a watch or on their next failed request.
4. Total unavailability for one shard: ~3–5 s for writes. Other shards are unaffected. With
   `read_from_replicas`, reads on the shard keep working throughout.

### 9.2 Split-Brain Protection
- Every promotion bumps the cluster **epoch**; nodes reject control commands with an older epoch.
- A returning old primary sees a newer epoch and is demoted to a replica of the new primary
  (full resync).
- Optional **write fencing**: a primary stops accepting writes if it cannot reach the coordinator or
  a majority of its replicas for longer than the failover timeout, which closes the window where both
  nodes accept writes.

### 9.3 Coordinator HA
- 3 or 5 node etcd / Raft cluster across AZs. Tolerates 1 (or 2) failures.
- Off the data path: if the coordinator is completely down, reads and writes continue with the cached
  map; only failover and rebalancing are paused.

### 9.4 Zone and Region Failure
- Primary and replica of each shard are always in **different AZs**; primaries are spread evenly
  across AZs so losing one AZ promotes ~1/3 of shards and keeps the cluster serving.
- Multi-region: run an independent cache cluster per region (caches are regional; each fills from its
  regional source of truth). Cross-region replication is not worth the latency or complexity for a cache.

### 9.5 Cold Start / Thundering Herd
- A new or wiped node starts empty → miss storm on the database.
- Mitigations: replicas warm from the primary via full resync before taking traffic; **request
  coalescing** in the client (one loader per key); TTL **jitter** (±10%) so keys set together don't
  expire together.

---

## 10. Handling Scale

### Cluster Sizing
| Parameter | Value |
|-----------|-------|
| Primary shards | 32 |
| Replicas per shard | 1 (2 for stricter HA) |
| Node type | 64 GB RAM, 4–8 vCPU, 10 Gbps |
| Total nodes | 64 |
| Total usable memory | 32 × 50 GB = 1.6 TB (~20% headroom over 1.3 TB) |
| Throughput capacity | 32 primaries × 50k+ RPS = 1.6M+ RPS (16× headroom) |

### Scaling Out
- **More data** → add shards. With consistent hashing ~1/N keys remap; either let them refill on miss,
  or migrate keys in the background (dual-read old/new owner during migration).
- **More reads** → add replicas per shard and enable `read_from_replicas`.
- **Bigger nodes** → fewer shards but longer full resyncs and larger failure blast radius; prefer
  many medium nodes.

### Per-Node Performance
- Event-loop (epoll) server; single-threaded data structure access avoids locking. Optionally
  multi-threaded I/O with a single executor thread (Redis 6 model), or shard the keyspace across
  cores inside one host.
- Memory: slab allocator / jemalloc to reduce fragmentation; pre-size the hash table; incremental
  rehashing to avoid latency spikes.
- Avoid O(n) commands on the hot path (no `KEYS *`).

---

## 11. Key Design Decisions

### 11.1 Primary/Replica vs. Leaderless (Dynamo-style)
**Chose primary/replica.** Leaderless designs (any replica accepts writes, quorum reads, last-write-wins,
read repair) avoid failover but need tombstones for deletes. Tombstones conflict with LRU eviction: an
evicted tombstone can let an old value resurface. Quorum reads also touch multiple nodes, which hurts
latency. A single writer per shard keeps LRU and TTL purely local.

### 11.2 Asynchronous vs. Synchronous Replication
**Chose asynchronous.** Synchronous replication adds a cross-AZ round trip to every write and makes
availability depend on the replica being up. The requirements explicitly accept eventual consistency,
and the cost (a few ms of acknowledged writes lost on primary crash) is acceptable for a cache.

### 11.3 Client-Side Routing vs. Proxy Tier
**Chose client-side routing.** One hop instead of two, and no proxy fleet to scale and make highly
available. Downside: a smarter client library per language. Mitigation: RESP compatibility lets us
build on existing Redis cluster-aware clients; a proxy (e.g. Envoy / twemproxy) can still be added for
clients that cannot embed the library.

### 11.4 Consistent Hashing vs. Modulo
**Chose consistent hashing to shards.** Modulo hashing remaps almost every key on resize (mass cold
misses). Hashing to shard IDs instead of hosts keeps failover from remapping any keys.

### 11.5 Exact vs. Approximate LRU
**Chose approximate (sampled) LRU at production scale.** It saves about 12 GB of pointers at 1B keys and
avoids list writes on every read, with near-identical hit rates. Exact LRU is used where key counts are
small or for testing.

### 11.6 Lazy + Active Expiration vs. Timer Structure
**Chose lazy + sampled active expiration.** Lazy expiry ensures an expired value is never returned;
probabilistic sampling reclaims memory with bounded CPU and no per-key timer memory.

---

## 12. Technology Choices

| Component | Choice | Rationale |
|-----------|--------|-----------|
| Cache node | Redis (cluster mode) or custom C++/Go/Rust server | Redis already implements LRU/TTL/replication; custom only if specific needs justify it |
| Wire protocol | RESP2 | Ecosystem of clients and tools |
| Coordinator | etcd (Raft) | Strongly consistent cluster map, watches, leader election |
| Hash function | xxHash64 (or MurmurHash3) | Fast, good distribution |
| Memory allocator | jemalloc | Low fragmentation |
| Metrics | Prometheus + Grafana | Hit ratio, p99 latency, memory, evictions, replication lag |
| Deployment | Kubernetes StatefulSets or VMs with anti-affinity across AZs | Stable identities, AZ spreading |

---

## 13. Monitoring and Alerting

| Metric | Alert threshold |
|--------|-----------------|
| p99 latency | > 5 ms (half the SLO) |
| Hit ratio | Drop > 10% from baseline |
| Used memory / max memory | > 90% sustained with high eviction rate |
| Eviction rate | Sudden spike (working set > capacity → add shards) |
| Replication lag (offset delta) | > 1 s or growing |
| Shard status | Any shard `DOWN` or without a healthy replica |
| Failovers | Any failover (page if > 1 per hour) |

---

## 14. Summary

| Requirement | How it is met |
|-------------|---------------|
| Set / Get / Delete | RESP commands on the shard primary, O(1) hash-map operations |
| Configurable expiration | Absolute `expire_at` per entry; lazy + sampled active expiration |
| LRU eviction | Per-node memory budget; evict least recently used (exact list or sampled approximation) on write |
| High availability | Primary + cross-AZ replica per shard, coordinator-driven failover in ~3–5 s, coordinator off the data path |
| Eventual consistency | Asynchronous replication with backlog-based partial resync |
| < 10 ms latency | Single network hop via client-side consistent hashing, in-memory O(1) operations → ~1–2 ms p99 |
| 1 TB / 100k RPS | 32 shards × 50 GB usable (1.6 TB), 64 nodes; ~3k RPS per primary vs. 50k+ capacity |
