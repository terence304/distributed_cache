import asyncio
import logging
import random
from typing import Awaitable, Callable, Optional, Union

import httpx

from cache.client.ring import HashRing
from cache.node.commands import MAX_KEY_SIZE, MAX_TTL_MS, MAX_VALUE_SIZE, MIN_TTL_MS
from cache.protocol.resp import ProtocolError, RespError, RespParser, encode

logger = logging.getLogger("cache.client")

Key = Union[str, bytes]


class CacheError(Exception):
    pass


class CacheUnavailableError(CacheError):
    pass


class _ShardDown(Exception):
    pass


class _Connection:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader, self.writer = reader, writer
        self.parser = RespParser()
        self.pending: list = []

    async def call(self, args: list[bytes]):
        self.writer.write(encode(args))
        await self.writer.drain()
        while not self.pending:
            data = await self.reader.read(65536)
            if not data:
                raise ConnectionError("connection closed by node")
            self.pending += self.parser.feed(data)
        return self.pending.pop(0)

    def close(self) -> None:
        self.writer.close()


class _NodePool:
    def __init__(self, host: str, port: int, size: int):
        self.host, self.port = host, port
        self._idle: list[_Connection] = []
        self._slots = asyncio.Semaphore(size)

    async def acquire(self) -> _Connection:
        await self._slots.acquire()
        try:
            if self._idle:
                return self._idle.pop()
            return _Connection(*await asyncio.open_connection(self.host, self.port))
        except BaseException:
            self._slots.release()
            raise

    def release(self, conn: _Connection, healthy: bool) -> None:
        if healthy:
            self._idle.append(conn)
        else:
            conn.close()
        self._slots.release()

    def close(self) -> None:
        for conn in self._idle:
            conn.close()
        self._idle.clear()


def _key(key: Key) -> bytes:
    data = key.encode() if isinstance(key, str) else key
    if len(data) > MAX_KEY_SIZE:
        raise ValueError(f"key larger than {MAX_KEY_SIZE} bytes")
    return data


def _ttl_ms(ttl: float) -> int:
    ms = int(ttl * 1000)
    if not MIN_TTL_MS <= ms <= MAX_TTL_MS:
        raise ValueError("ttl must be between 1 second and 30 days")
    return ms


class CacheClient:
    """Cluster-aware async client: consistent hashing to shards, per-node pools, map refresh + single retry."""

    def __init__(self, coordinator_url: str, timeout: float = 0.05, read_from_replicas: bool = False,
                 pool_size: int = 16, coordinator_timeout: float = 1.0, min_refresh_interval: float = 0.1):
        self.coordinator_url = coordinator_url.rstrip("/")
        self.timeout = timeout
        self.read_from_replicas = read_from_replicas
        self.pool_size = pool_size
        self.min_refresh_interval = min_refresh_interval
        self.refreshes = 0
        self._refresh_task: Optional[asyncio.Task] = None
        self._last_refresh = 0.0
        self._http = httpx.AsyncClient(timeout=coordinator_timeout)
        self._map: dict = {"epoch": 0, "shards": []}
        self._ring: Optional[HashRing] = None
        self._ring_ids: tuple = ()
        self._pools: dict[str, _NodePool] = {}
        self._inflight: dict[bytes, asyncio.Future] = {}

    async def __aenter__(self) -> "CacheClient":
        await self.connect()
        return self

    async def __aexit__(self, *exc) -> None:
        await self.close()

    async def connect(self) -> None:
        if not await self._fetch_map():
            raise CacheUnavailableError(f"cannot fetch cluster map from {self.coordinator_url}")

    async def close(self) -> None:
        for pool in self._pools.values():
            pool.close()
        self._pools.clear()
        await self._http.aclose()

    async def refresh(self) -> None:
        """Re-fetch the cluster map; concurrent callers share one request, and refreshes are rate-limited."""
        loop = asyncio.get_running_loop()
        if self._refresh_task is None:
            if loop.time() - self._last_refresh < self.min_refresh_interval:
                return
            self.refreshes += 1
            self._last_refresh = loop.time()
            self._refresh_task = asyncio.create_task(self._fetch_map())
            self._refresh_task.add_done_callback(lambda _: setattr(self, "_refresh_task", None))
        await asyncio.shield(self._refresh_task)

    async def _fetch_map(self) -> bool:
        try:
            resp = await self._http.get(f"{self.coordinator_url}/cluster")
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            logger.warning("cluster map refresh failed, keeping cached map: %s", exc)
            return False
        cmap = resp.json()
        if cmap["epoch"] >= self._map["epoch"]:
            self._map = cmap
            ids = tuple(sorted(s["id"] for s in cmap["shards"]))
            if ids != self._ring_ids:
                self._ring, self._ring_ids = HashRing(ids), ids
        return True

    def shard_for(self, key: Key) -> int:
        return self._ring.lookup(_key(key))

    def _route(self, key: bytes, write: bool) -> str:
        sid = self._ring.lookup(key)
        shard = next(s for s in self._map["shards"] if s["id"] == sid)
        if shard["status"] != "OK":
            raise _ShardDown(f"shard {sid} is {shard['status']}")
        if not write and self.read_from_replicas:
            return random.choice([shard["primary"], *shard["replicas"]])
        return shard["primary"]

    def _pool(self, addr: str) -> _NodePool:
        pool = self._pools.get(addr)
        if pool is None:
            host, port = addr.rsplit(":", 1)
            pool = self._pools[addr] = _NodePool(host, int(port), self.pool_size)
        return pool

    async def _call(self, addr: str, args: list[bytes]):
        pool = self._pool(addr)
        conn = await pool.acquire()
        healthy = False
        try:
            reply = await conn.call(args)
            healthy = True
            return reply
        finally:
            pool.release(conn, healthy)

    async def _execute(self, key: bytes, args: list[bytes], write: bool):
        last: object = None
        for attempt in range(2):
            try:
                addr = self._route(key, write)
                reply = await asyncio.wait_for(self._call(addr, args), self.timeout)
            except (OSError, ConnectionError, asyncio.TimeoutError, ProtocolError, _ShardDown) as exc:
                last = exc
            else:
                if not isinstance(reply, RespError):
                    return reply
                if not str(reply).startswith("READONLY"):
                    raise CacheError(str(reply))
                last = reply
            if attempt == 0:
                await self.refresh()
        raise CacheUnavailableError(f"{args[0].decode()} failed after map refresh: {last!r}")

    async def set(self, key: Key, value: Union[bytes, str], ttl: Optional[float] = None) -> None:
        k = _key(key)
        v = value.encode() if isinstance(value, str) else value
        if len(v) > MAX_VALUE_SIZE:
            raise ValueError(f"value larger than {MAX_VALUE_SIZE} bytes")
        args = [b"SET", k, v]
        if ttl is not None:
            args += [b"PX", str(_ttl_ms(ttl)).encode()]
        await self._execute(k, args, write=True)

    async def get(self, key: Key) -> Optional[bytes]:
        k = _key(key)
        return await self._execute(k, [b"GET", k], write=False)

    async def delete(self, key: Key) -> bool:
        k = _key(key)
        return await self._execute(k, [b"DEL", k], write=True) == 1

    async def expire(self, key: Key, ttl: float) -> bool:
        k = _key(key)
        seconds = max(1, round(_ttl_ms(ttl) / 1000))
        return await self._execute(k, [b"EXPIRE", k, str(seconds).encode()], write=True) == 1

    async def ttl(self, key: Key) -> int:
        k = _key(key)
        return await self._execute(k, [b"TTL", k], write=False)

    async def get_or_load(self, key: Key, loader: Callable[[], Awaitable[bytes]], ttl: Optional[float] = None,
                          jitter: float = 0.1) -> bytes:
        """Cache-aside read with request coalescing (one loader per key) and TTL jitter."""
        k = _key(key)
        value = await self.get(k)
        if value is not None:
            return value
        inflight = self._inflight.get(k)
        if inflight is not None:
            return await asyncio.shield(inflight)
        future = asyncio.get_running_loop().create_future()
        self._inflight[k] = future
        try:
            value = await loader()
            if ttl is not None:
                ttl_ms = min(max(int(ttl * 1000 * random.uniform(1 - jitter, 1 + jitter)), MIN_TTL_MS), MAX_TTL_MS)
                ttl = ttl_ms / 1000
            await self.set(k, value, ttl)
            future.set_result(value)
            return value
        except asyncio.CancelledError:
            future.cancel()
            raise
        except Exception as exc:
            future.set_exception(exc)
            future.exception()
            raise
        finally:
            del self._inflight[k]
