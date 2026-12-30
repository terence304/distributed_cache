import asyncio
import time

import pytest

from cache.coordinator.app import Coordinator, HttpNodeTransport, create_coordinator_app
from cache.http import HttpServer
from cache.node.server import CacheNode
from cache.protocol.resp import RespParser, encode


class FakeClock:
    def __init__(self, start_ms: int = 1_000_000):
        self.now = start_ms

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


@pytest.fixture
def clock():
    return FakeClock()


class RawConn:
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.parser = RespParser()
        self.pending: list = []

    @classmethod
    async def open(cls, port: int, host: str = "127.0.0.1") -> "RawConn":
        return cls(*await asyncio.open_connection(host, port))

    async def send_raw(self, data: bytes) -> None:
        self.writer.write(data)
        await self.writer.drain()

    async def read_replies(self, n: int) -> list:
        while len(self.pending) < n:
            data = await asyncio.wait_for(self.reader.read(65536), 2)
            if not data:
                raise ConnectionError("closed")
            self.pending += self.parser.feed(data)
        replies, self.pending = self.pending[:n], self.pending[n:]
        return replies

    async def call(self, *args):
        await self.send_raw(encode([a if isinstance(a, bytes) else str(a).encode() for a in args]))
        return (await self.read_replies(1))[0]

    async def close(self) -> None:
        self.writer.close()


@pytest.fixture
async def make_node():
    nodes = []

    async def factory(**kwargs) -> CacheNode:
        kwargs.setdefault("node_id", f"n{len(nodes)}")
        kwargs.setdefault("shard_id", 0)
        kwargs.setdefault("host", "127.0.0.1")
        kwargs.setdefault("port", 0)
        kwargs.setdefault("max_memory", 10_000_000)
        node = CacheNode(**kwargs)
        await node.start()
        nodes.append(node)
        return node

    yield factory
    for node in nodes:
        await node.stop()


class Cluster:
    def __init__(self, shards: int, replicas: int, heartbeat: float):
        self.n_shards, self.n_replicas, self.heartbeat = shards, replicas, heartbeat
        self.nodes: dict[str, CacheNode] = {}
        self.coordinator: Coordinator = None
        self.http: HttpServer = None
        self._loop_task = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.http.port}"

    async def start_node(self, node_id: str, shard: int, port: int = 0, admin_port: int = 0, **kwargs) -> CacheNode:
        node = CacheNode(node_id=node_id, shard_id=shard, host="127.0.0.1", port=port, admin_port=admin_port,
                         max_memory=10_000_000, **kwargs)
        await node.start()
        self.nodes[node_id] = node
        return node

    async def start(self) -> None:
        topo = {"shards": []}
        for s in range(self.n_shards):
            primary = await self.start_node(f"s{s}n0", s)
            members = [primary]
            for r in range(1, self.n_replicas + 1):
                members.append(await self.start_node(f"s{s}n{r}", s, role="replica",
                                                     primary_addr=("127.0.0.1", primary.port)))
            topo["shards"].append({"id": s, "nodes": [
                {"id": n.node_id, "host": "127.0.0.1", "port": n.port, "admin_port": n.admin_port} for n in members
            ]})
        self.coordinator = Coordinator(topo, heartbeat_interval=self.heartbeat, miss_threshold=3,
                                       transport=HttpNodeTransport(timeout=0.2))
        self.http = HttpServer(create_coordinator_app(self.coordinator), "127.0.0.1", 0)
        await self.http.start()
        self._loop_task = asyncio.create_task(self.coordinator.run())
        await eventually(lambda: all(n.link_up for n in self.nodes.values() if n.role == "replica"))

    def primary(self, shard: int) -> CacheNode:
        addr = self.coordinator.cluster_map()["shards"][shard]["primary"]
        return next(n for n in self.nodes.values() if f"127.0.0.1:{n.port}" == addr)

    async def stop(self) -> None:
        if self._loop_task:
            self._loop_task.cancel()
            await asyncio.gather(self._loop_task, return_exceptions=True)
        if self.http:
            await self.http.stop()
        if self.coordinator:
            await self.coordinator.transport.close()
        await asyncio.gather(*(node.stop() for node in self.nodes.values()))


@pytest.fixture
async def make_cluster():
    clusters = []

    async def factory(shards: int = 3, replicas: int = 1, heartbeat: float = 0.05) -> Cluster:
        cluster = Cluster(shards, replicas, heartbeat)
        clusters.append(cluster)
        await cluster.start()
        return cluster

    yield factory
    for cluster in clusters:
        await cluster.stop()


async def eventually(check, timeout: float = 3.0, interval: float = 0.02):
    deadline = time.monotonic() + timeout
    while True:
        try:
            result = check()
            if asyncio.iscoroutine(result):
                result = await result
            if result is not False:
                return result
        except AssertionError:
            if time.monotonic() >= deadline:
                raise
        if time.monotonic() >= deadline:
            raise AssertionError("condition not met before timeout")
        await asyncio.sleep(interval)
