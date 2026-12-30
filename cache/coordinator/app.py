import asyncio
import logging
from dataclasses import dataclass, field
from typing import Optional

import httpx
from fastapi import FastAPI

logger = logging.getLogger("cache.coordinator")


@dataclass(eq=False)
class Member:
    id: str
    host: str
    port: int
    admin_port: int
    misses: int = 0
    alive: bool = True
    health: Optional[dict] = None

    @property
    def addr(self) -> str:
        return f"{self.host}:{self.port}"


@dataclass(eq=False)
class Shard:
    id: int
    members: list[Member]
    primary: Member
    status: str = "OK"


@dataclass
class HttpNodeTransport:
    timeout: float = 0.5
    _client: httpx.AsyncClient = field(init=False, repr=False, default=None)

    def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout)
        return self._client

    async def _call(self, method: str, member: Member, path: str, body: Optional[dict] = None) -> Optional[dict]:
        try:
            resp = await self._http().request(method, f"http://{member.host}:{member.admin_port}{path}", json=body)
        except httpx.HTTPError:
            return None
        if resp.status_code != 200:
            logger.warning("%s %s on %s -> %d %s", method, path, member.id, resp.status_code, resp.text)
            return None
        return resp.json()

    async def health(self, member: Member) -> Optional[dict]:
        return await self._call("GET", member, "/health")

    async def promote(self, member: Member, epoch: int) -> bool:
        return await self._call("POST", member, "/promote", {"epoch": epoch}) is not None

    async def replicaof(self, member: Member, primary: Member, epoch: int) -> bool:
        body = {"host": primary.host, "port": primary.port, "epoch": epoch}
        return await self._call("POST", member, "/replicaof", body) is not None

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()


class Coordinator:
    """Owns the cluster map, heartbeats every node, and drives failover / rejoin with epoch fencing."""

    def __init__(self, topology: dict, heartbeat_interval: float = 1.0, miss_threshold: int = 3, transport=None):
        self.epoch = 1
        self.heartbeat_interval = heartbeat_interval
        self.miss_threshold = miss_threshold
        self.transport = transport or HttpNodeTransport()
        self.shards: list[Shard] = []
        for spec in topology["shards"]:
            members = [Member(n["id"], n["host"], n["port"], n["admin_port"]) for n in spec["nodes"]]
            self.shards.append(Shard(spec["id"], members, members[0]))

    def cluster_map(self) -> dict:
        return {
            "epoch": self.epoch,
            "shards": [
                {
                    "id": s.id,
                    "primary": s.primary.addr,
                    "replicas": [m.addr for m in s.members if m is not s.primary and m.alive],
                    "status": s.status,
                }
                for s in self.shards
            ],
        }

    async def run(self) -> None:
        while True:
            try:
                await self.check_once()
            except Exception:
                logger.exception("heartbeat round failed")
            await asyncio.sleep(self.heartbeat_interval)

    async def check_once(self) -> None:
        members = [m for s in self.shards for m in s.members]
        healths = await asyncio.gather(*(self.transport.health(m) for m in members))
        for member, health in zip(members, healths):
            if health is not None:
                member.health, member.misses, member.alive = health, 0, True
            else:
                member.misses += 1
                if member.misses >= self.miss_threshold:
                    member.alive = False
        for shard in self.shards:
            await self._reconcile(shard)

    async def _reconcile(self, shard: Shard) -> None:
        if not shard.primary.alive or shard.status == "DOWN":
            if not await self._failover(shard):
                return
        primary = shard.primary
        if primary.health and primary.health.get("role") != "primary":
            if await self.transport.promote(primary, self.epoch):
                primary.health = {**primary.health, "role": "primary", "primary": None}
        for m in shard.members:
            if m is primary or not m.alive or m.health is None:
                continue
            if m.health.get("role") != "replica" or m.health.get("primary") != primary.addr:
                logger.info("shard %d: pointing %s at primary %s", shard.id, m.id, primary.id)
                if await self.transport.replicaof(m, primary, self.epoch):
                    m.health = {**m.health, "role": "replica", "primary": primary.addr}

    async def _failover(self, shard: Shard) -> bool:
        candidates = [m for m in shard.members if m.alive and m.health is not None and (m is not shard.primary or shard.status == "DOWN")]
        candidates.sort(key=lambda m: m.health.get("offset", 0), reverse=True)
        for candidate in candidates:
            self.epoch += 1
            if await self.transport.promote(candidate, self.epoch):
                logger.warning("shard %d: failover %s -> %s (epoch %d)", shard.id, shard.primary.id, candidate.id, self.epoch)
                candidate.health = {**candidate.health, "role": "primary", "primary": None}
                shard.primary, shard.status = candidate, "OK"
                return True
        if shard.status != "DOWN":
            logger.error("shard %d: no live replica, marking DOWN", shard.id)
        shard.status = "DOWN"
        return False


def create_coordinator_app(coordinator: Coordinator) -> FastAPI:
    app = FastAPI(title="cache-coordinator")

    @app.get("/cluster")
    async def cluster():
        return coordinator.cluster_map()

    @app.get("/health")
    async def health():
        return {"status": "ok", "epoch": coordinator.epoch}

    return app
