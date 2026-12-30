import argparse
import asyncio
import json

from cache.cli import setup_logging, wait_for_shutdown
from cache.coordinator.app import Coordinator, create_coordinator_app
from cache.http import HttpServer


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run the distributed cache coordinator")
    p.add_argument("--topology", required=True, help="JSON file: {shards: [{id, nodes: [{id, host, port, admin_port}]}]}")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--heartbeat", type=float, default=1.0, help="seconds between health checks")
    p.add_argument("--miss-threshold", type=int, default=3)
    p.add_argument("--log-level", default="info")
    return p.parse_args()


async def main() -> None:
    args = parse_args()
    setup_logging(args.log_level, "coordinator")
    with open(args.topology) as f:
        coordinator = Coordinator(json.load(f), heartbeat_interval=args.heartbeat, miss_threshold=args.miss_threshold)
    server = HttpServer(create_coordinator_app(coordinator), args.host, args.port)
    await server.start()
    loop_task = asyncio.create_task(coordinator.run())
    await wait_for_shutdown()
    loop_task.cancel()
    await asyncio.gather(loop_task, return_exceptions=True)
    await server.stop()
    await coordinator.transport.close()


if __name__ == "__main__":
    asyncio.run(main())
