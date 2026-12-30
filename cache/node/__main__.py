import argparse
import asyncio

from cache.cli import parse_addr, parse_size, setup_logging, wait_for_shutdown
from cache.node.server import CacheNode


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run a distributed cache node")
    p.add_argument("--id", required=True)
    p.add_argument("--shard", type=int, required=True)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--admin-port", type=int, required=True)
    p.add_argument("--max-memory", default="100MB", help="memory budget, e.g. 512MB, 50GB")
    p.add_argument("--role", choices=["primary", "replica"], default="primary")
    p.add_argument("--primary", help="host:port of the primary (replicas only)")
    p.add_argument("--backlog-size", type=int, default=100_000)
    p.add_argument("--log-level", default="info")
    args = p.parse_args()
    if args.role == "replica" and not args.primary:
        p.error("--primary is required for replicas")
    return args


async def main() -> None:
    args = parse_args()
    setup_logging(args.log_level, args.id)
    node = CacheNode(
        node_id=args.id,
        shard_id=args.shard,
        host=args.host,
        port=args.port,
        admin_port=args.admin_port,
        max_memory=parse_size(args.max_memory),
        role=args.role,
        primary_addr=parse_addr(args.primary) if args.primary else None,
        backlog_size=args.backlog_size,
    )
    await node.start()
    await wait_for_shutdown()
    await node.stop()


if __name__ == "__main__":
    asyncio.run(main())
