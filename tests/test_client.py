import asyncio

import pytest

from cache.client.client import CacheClient, CacheUnavailableError
from tests.conftest import eventually


@pytest.fixture
async def client_for():
    clients = []

    async def factory(cluster, **kwargs) -> CacheClient:
        kwargs.setdefault("timeout", 1.0)
        client = CacheClient(cluster.url, **kwargs)
        await client.connect()
        clients.append(client)
        return client

    yield factory
    for client in clients:
        await client.close()


def key_on_shard(client, shard: int) -> str:
    return next(k for k in (f"key{i}" for i in range(10_000)) if client.shard_for(k) == shard)


async def test_set_get_delete_spread_across_shards(make_cluster, client_for):
    cluster = await make_cluster(shards=3)
    client = await client_for(cluster)
    for i in range(300):
        await client.set(f"k{i}", f"v{i}".encode())
    assert [await client.get(f"k{i}") for i in range(300)] == [f"v{i}".encode() for i in range(300)]
    for s in range(3):
        assert len(cluster.primary(s).store) > 50
    assert await client.delete("k0") is True
    assert await client.delete("k0") is False
    assert await client.get("k0") is None


async def test_ttl_and_expire(make_cluster, client_for):
    cluster = await make_cluster(shards=2)
    client = await client_for(cluster)
    await client.set("a", b"1", ttl=100)
    assert 99 <= await client.ttl("a") <= 100
    await client.set("b", b"2")
    assert await client.ttl("b") == -1
    assert await client.expire("b", 50) is True
    assert 49 <= await client.ttl("b") <= 50
    assert await client.expire("missing", 50) is False
    assert await client.ttl("missing") == -2


async def test_client_side_validation_makes_no_network_call(make_cluster, client_for):
    cluster = await make_cluster(shards=1)
    client = await client_for(cluster)
    with pytest.raises(ValueError):
        await client.set("k" * 513, b"v")
    with pytest.raises(ValueError):
        await client.set("k", b"v" * (1024 * 1024 + 1))
    with pytest.raises(ValueError):
        await client.set("k", b"v", ttl=0.5)
    with pytest.raises(ValueError):
        await client.set("k", b"v", ttl=31 * 86400)
    assert cluster.primary(0).store.stats()["misses"] == 0 and len(cluster.primary(0).store) == 0


async def test_stale_map_pointing_at_replica_is_refreshed(make_cluster, client_for):
    cluster = await make_cluster(shards=2)
    client = await client_for(cluster)
    shard = client._map["shards"][0]
    shard["primary"], shard["replicas"] = shard["replicas"][0], [shard["primary"]]
    key = key_on_shard(client, 0)
    await client.set(key, b"v")
    assert await client.get(key) == b"v"
    assert client.refreshes == 1


async def test_concurrent_failures_share_one_map_refresh(make_cluster, client_for):
    cluster = await make_cluster(shards=1)
    client = await client_for(cluster)
    shard = client._map["shards"][0]
    shard["primary"], shard["replicas"] = shard["replicas"][0], [shard["primary"]]
    await asyncio.gather(*(client.set(f"k{i}", b"v") for i in range(20)))
    assert client.refreshes == 1
    assert len(cluster.primary(0).store) == 20


async def test_reads_from_replicas(make_cluster, client_for):
    cluster = await make_cluster(shards=1)
    writer = await client_for(cluster)
    await writer.set("k", b"v")
    replica = cluster.nodes["s0n1"]
    await eventually(lambda: replica.store.get(b"k") == b"v")
    reader = await client_for(cluster, read_from_replicas=True)
    for _ in range(50):
        assert await reader.get("k") == b"v"
    assert replica.store.hits > 1


async def test_client_survives_primary_failover(make_cluster, client_for):
    cluster = await make_cluster(shards=2)
    client = await client_for(cluster, timeout=0.2)
    key = key_on_shard(client, 1)
    await client.set(key, b"before")
    await eventually(lambda: cluster.nodes["s1n1"].store.get(key.encode()) == b"before")
    await cluster.nodes["s1n0"].stop()

    async def write_succeeds():
        try:
            await client.set(key, b"after")
            return True
        except CacheUnavailableError:
            return False

    await eventually(write_succeeds, timeout=5)
    assert await client.get(key) == b"after"
    assert cluster.nodes["s1n1"].role == "primary"
    assert client._map["epoch"] == 2


async def test_down_shard_fails_fast_other_shards_keep_working(make_cluster, client_for):
    cluster = await make_cluster(shards=2)
    client = await client_for(cluster, timeout=0.2)
    await cluster.nodes["s0n0"].stop()
    await cluster.nodes["s0n1"].stop()
    await eventually(lambda: cluster.coordinator.cluster_map()["shards"][0]["status"] == "DOWN", timeout=5)
    with pytest.raises(CacheUnavailableError):
        await client.get(key_on_shard(client, 0))
    other = key_on_shard(client, 1)
    await client.set(other, b"ok")
    assert await client.get(other) == b"ok"


async def test_keeps_cached_map_when_coordinator_is_down(make_cluster, client_for):
    cluster = await make_cluster(shards=2)
    client = await client_for(cluster)
    await cluster.http.stop()
    await client.refresh()
    await client.set("k", b"v")
    assert await client.get("k") == b"v"


async def test_get_or_load_coalesces_concurrent_misses(make_cluster, client_for):
    cluster = await make_cluster(shards=1)
    client = await client_for(cluster)
    calls = 0

    async def loader():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return b"loaded"

    results = await asyncio.gather(*(client.get_or_load("hot", loader, ttl=100) for _ in range(10)))
    assert results == [b"loaded"] * 10
    assert calls == 1
    assert 90 <= await client.ttl("hot") <= 110
    assert await client.get_or_load("hot", loader, ttl=100) == b"loaded"
    assert calls == 1
