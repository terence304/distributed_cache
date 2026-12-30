from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from cache.http import HttpServer
from cache.node.server import CacheNode, StaleEpochError


class PromoteRequest(BaseModel):
    epoch: int


class ReplicaOfRequest(BaseModel):
    host: str
    port: int
    epoch: int


def create_admin_app(node: CacheNode) -> FastAPI:
    app = FastAPI(title=f"cache-node {node.node_id}")

    @app.get("/health")
    async def health():
        return node.health()

    @app.get("/stats")
    async def stats():
        return node.stats()

    @app.post("/promote")
    async def promote(req: PromoteRequest):
        try:
            await node.promote(req.epoch)
        except StaleEpochError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return node.health()

    @app.post("/replicaof")
    async def replicaof(req: ReplicaOfRequest):
        try:
            await node.replicaof(req.host, req.port, req.epoch)
        except StaleEpochError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return node.health()

    return app


class AdminServer(HttpServer):
    def __init__(self, node: CacheNode, host: str, port: int):
        super().__init__(create_admin_app(node), host, port)
