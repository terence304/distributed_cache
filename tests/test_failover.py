from tests.conftest import RawConn, eventually


async def test_failover_promotes_replica_and_bumps_epoch(make_cluster):
    cluster = await make_cluster(shards=1)
    old, replica = cluster.nodes["s0n0"], cluster.nodes["s0n1"]
    conn = await RawConn.open(old.port)
    await conn.call("SET", "k", "v")
    await eventually(lambda: replica.store.get(b"k") == b"v")
    await conn.close()
    await old.stop()
    await eventually(lambda: cluster.coordinator.cluster_map()["shards"][0]["primary"] == f"127.0.0.1:{replica.port}")
    assert replica.role == "primary"
    assert cluster.coordinator.cluster_map()["epoch"] == 2
    assert replica.epoch == 2


async def test_restarted_old_primary_rejoins_as_replica(make_cluster):
    cluster = await make_cluster(shards=1)
    old, replica = cluster.nodes["s0n0"], cluster.nodes["s0n1"]
    port, admin_port = old.port, old.admin_port
    await old.stop()
    await eventually(lambda: replica.role == "primary")
    conn = await RawConn.open(replica.port)
    await conn.call("SET", "after", "failover")
    await conn.close()

    reborn = await cluster.start_node("s0n0", 0, port=port, admin_port=admin_port)
    assert reborn.role == "primary"
    await eventually(lambda: reborn.role == "replica" and reborn.link_up)
    assert reborn.primary_addr == ("127.0.0.1", replica.port)
    await eventually(lambda: reborn.store.get(b"after") == b"failover")
    assert cluster.coordinator.cluster_map()["shards"][0]["replicas"] == [f"127.0.0.1:{port}"]
    c = await RawConn.open(port)
    assert str(await c.call("SET", "x", "y")).startswith("READONLY")
    await c.close()


async def test_whole_shard_down_then_recovers(make_cluster):
    cluster = await make_cluster(shards=2)
    a, b = cluster.nodes["s0n0"], cluster.nodes["s0n1"]
    ports = (b.port, b.admin_port)
    await a.stop()
    await b.stop()
    await eventually(lambda: cluster.coordinator.cluster_map()["shards"][0]["status"] == "DOWN", timeout=5)
    assert cluster.coordinator.cluster_map()["shards"][1]["status"] == "OK"
    back = await cluster.start_node("s0n1", 0, port=ports[0], admin_port=ports[1], role="replica",
                                    primary_addr=("127.0.0.1", a.port))
    await eventually(lambda: cluster.coordinator.cluster_map()["shards"][0]["status"] == "OK", timeout=5)
    assert back.role == "primary"
