"""Load generator for the distributed cache: throughput, latency percentiles, and failover impact."""

import argparse
import asyncio
import os
import random
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cache.client.client import CacheClient, CacheError  # noqa: E402


def percentile(sorted_values: list[float], p: float) -> float:
    if not sorted_values:
        return float("nan")
    return sorted_values[min(len(sorted_values) - 1, int(len(sorted_values) * p))]


def kill_primary(node_id: str) -> None:
    import json

    state = json.loads((Path(__file__).resolve().parent.parent / ".cluster" / "state.json").read_text())
    os.kill(state["pids"][node_id], signal.SIGKILL)
    print(f"[{time.strftime('%X')}] killed {node_id}")


async def worker(client: CacheClient, args, deadline: float, latencies: list, errors: list) -> None:
    value = os.urandom(args.value_size)
    while (now := time.perf_counter()) < deadline:
        key = f"key:{random.randrange(args.keys)}"
        start = time.perf_counter()
        try:
            if random.random() < args.read_ratio:
                await client.get(key)
            else:
                await client.set(key, value, ttl=args.ttl)
            latencies.append(time.perf_counter() - start)
        except CacheError:
            errors.append(now)


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--coordinator", default="http://127.0.0.1:9000")
    p.add_argument("--concurrency", type=int, default=50)
    p.add_argument("--duration", type=float, default=10.0)
    p.add_argument("--keys", type=int, default=10_000)
    p.add_argument("--value-size", type=int, default=1024)
    p.add_argument("--read-ratio", type=float, default=0.8)
    p.add_argument("--ttl", type=float, default=300)
    p.add_argument("--timeout", type=float, default=1.0)
    p.add_argument("--read-from-replicas", action="store_true")
    p.add_argument("--kill-at", type=float, help="seconds into the run to SIGKILL --kill-node")
    p.add_argument("--kill-node", default="s0n0")
    args = p.parse_args()

    async with CacheClient(args.coordinator, timeout=args.timeout, read_from_replicas=args.read_from_replicas,
                           pool_size=max(4, args.concurrency // 2)) as client:
        latencies: list[float] = []
        errors: list[float] = []
        start = time.perf_counter()
        deadline = start + args.duration
        if args.kill_at is not None:
            asyncio.get_running_loop().call_later(args.kill_at, kill_primary, args.kill_node)
        await asyncio.gather(*(worker(client, args, deadline, latencies, errors) for _ in range(args.concurrency)))
        elapsed = time.perf_counter() - start

    latencies.sort()
    ms = [x * 1000 for x in latencies]
    print(f"ops: {len(latencies)} ok, {len(errors)} errors in {elapsed:.1f}s -> {len(latencies) / elapsed:,.0f} ops/s")
    print(f"latency ms: p50={percentile(ms, 0.50):.2f} p99={percentile(ms, 0.99):.2f} "
          f"p999={percentile(ms, 0.999):.2f} max={ms[-1] if ms else float('nan'):.2f}")
    if errors:
        window = max(errors) - min(errors)
        print(f"errors between t={min(errors) - start:.2f}s and t={max(errors) - start:.2f}s (window {window:.2f}s)")
    print(f"map refreshes: {client.refreshes}")


if __name__ == "__main__":
    asyncio.run(main())
