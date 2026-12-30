import httpx
from httpx import ASGITransport, AsyncClient

from cache.node.admin import create_admin_app
from tests.conftest import eventually


def admin_client(node) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=create_admin_app(node)), base_url="http://admin")


async def test_health_and_stats(make_node):
    node = await make_node(node_id="a", shard_id=2)
    node.handler.execute([b"SET", b"k", b"v"])
    async with admin_client(node) as client:
        health = (await client.get("/health")).json()
        assert health["node_id"] == "a" and health["shard"] == 2 and health["role"] == "primary"
        stats = (await client.get("/stats")).json()
        assert stats["keys"] == 1


async def test_promote_and_replicaof(make_node):
    primary = await make_node(node_id="p")
    replica = await make_node(node_id="r", role="replica", primary_addr=("127.0.0.1", primary.port))
    async with admin_client(replica) as client:
        resp = await client.post("/promote", json={"epoch": 1})
        assert resp.status_code == 200 and resp.json()["role"] == "primary"
    async with admin_client(primary) as client:
        resp = await client.post("/replicaof", json={"host": "127.0.0.1", "port": replica.port, "epoch": 1})
        assert resp.status_code == 200 and resp.json()["role"] == "replica"
    await eventually(lambda: primary.link_up)


async def test_stale_epoch_returns_409(make_node):
    node = await make_node()
    node.epoch = 5
    async with admin_client(node) as client:
        resp = await client.post("/replicaof", json={"host": "127.0.0.1", "port": 1, "epoch": 4})
        assert resp.status_code == 409
    assert node.role == "primary"


async def test_admin_server_listens_on_real_port(make_node):
    node = await make_node(admin_port=0)
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"http://127.0.0.1:{node.admin_port}/health")
    assert resp.json()["port"] == node.port
