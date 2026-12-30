from httpx import ASGITransport, AsyncClient

from cache.coordinator.app import Coordinator, create_coordinator_app


def topology(shards=1, nodes=2):
    return {
        "shards": [
            {
                "id": s,
                "nodes": [
                    {"id": f"s{s}n{n}", "host": "10.0.0.1", "port": 7000 + s * 10 + n, "admin_port": 8000 + s * 10 + n}
                    for n in range(nodes)
                ],
            }
            for s in range(shards)
        ]
    }


class FakeTransport:
    def __init__(self, coordinator_topology):
        self.nodes = {}
        for shard in coordinator_topology["shards"]:
            first = shard["nodes"][0]
            for i, n in enumerate(shard["nodes"]):
                self.nodes[n["id"]] = {
                    "up": True,
                    "role": "primary" if i == 0 else "replica",
                    "primary": None if i == 0 else f"{first['host']}:{first['port']}",
                    "offset": 0,
                    "epoch": 0,
                }
        self.calls = []

    async def health(self, member):
        state = self.nodes[member.id]
        if not state["up"]:
            return None
        return {"role": state["role"], "primary": state["primary"], "offset": state["offset"], "epoch": state["epoch"]}

    async def promote(self, member, epoch):
        state = self.nodes[member.id]
        self.calls.append(("promote", member.id, epoch))
        if not state["up"]:
            return False
        state.update(role="primary", primary=None, epoch=epoch)
        return True

    async def replicaof(self, member, primary, epoch):
        state = self.nodes[member.id]
        self.calls.append(("replicaof", member.id, primary.id, epoch))
        if not state["up"]:
            return False
        state.update(role="replica", primary=primary.addr, epoch=epoch)
        return True


def make(shards=1, nodes=2, threshold=3):
    topo = topology(shards, nodes)
    transport = FakeTransport(topo)
    return Coordinator(topo, miss_threshold=threshold, transport=transport), transport


def shard_map(coord, shard_id=0):
    return coord.cluster_map()["shards"][shard_id]


async def test_initial_cluster_map():
    coord, _ = make(shards=2)
    cmap = coord.cluster_map()
    assert cmap["epoch"] == 1
    assert cmap["shards"][0] == {"id": 0, "primary": "10.0.0.1:7000", "replicas": ["10.0.0.1:7001"], "status": "OK"}
    assert cmap["shards"][1]["primary"] == "10.0.0.1:7010"


async def test_healthy_cluster_makes_no_control_calls():
    coord, transport = make()
    for _ in range(5):
        await coord.check_once()
    assert transport.calls == []


async def test_no_failover_before_threshold():
    coord, transport = make()
    transport.nodes["s0n0"]["up"] = False
    await coord.check_once()
    await coord.check_once()
    assert shard_map(coord)["primary"] == "10.0.0.1:7000"
    assert transport.calls == []


async def test_miss_counter_resets_after_success():
    coord, transport = make()
    transport.nodes["s0n0"]["up"] = False
    await coord.check_once()
    await coord.check_once()
    transport.nodes["s0n0"]["up"] = True
    await coord.check_once()
    transport.nodes["s0n0"]["up"] = False
    await coord.check_once()
    await coord.check_once()
    assert shard_map(coord)["primary"] == "10.0.0.1:7000"


async def test_failover_promotes_replica_with_highest_offset():
    coord, transport = make(nodes=3)
    transport.nodes["s0n1"]["offset"] = 5
    transport.nodes["s0n2"]["offset"] = 9
    transport.nodes["s0n0"]["up"] = False
    for _ in range(3):
        await coord.check_once()
    assert ("promote", "s0n2", 2) in transport.calls
    assert ("replicaof", "s0n1", "s0n2", 2) in transport.calls
    cmap = coord.cluster_map()
    assert cmap["epoch"] == 2
    assert cmap["shards"][0] == {"id": 0, "primary": "10.0.0.1:7002", "replicas": ["10.0.0.1:7001"], "status": "OK"}


async def test_failover_affects_only_failed_shard():
    coord, transport = make(shards=2)
    transport.nodes["s1n0"]["up"] = False
    for _ in range(3):
        await coord.check_once()
    assert shard_map(coord, 0)["primary"] == "10.0.0.1:7000"
    assert shard_map(coord, 1)["primary"] == "10.0.0.1:7011"


async def test_returning_old_primary_is_demoted():
    coord, transport = make()
    transport.nodes["s0n0"]["up"] = False
    for _ in range(3):
        await coord.check_once()
    transport.calls.clear()
    transport.nodes["s0n0"]["up"] = True
    await coord.check_once()
    assert transport.calls == [("replicaof", "s0n0", "s0n1", 2)]
    assert transport.nodes["s0n0"]["role"] == "replica"
    assert shard_map(coord)["replicas"] == ["10.0.0.1:7000"]


async def test_shard_down_when_no_live_replica_then_recovers():
    coord, transport = make()
    transport.nodes["s0n0"]["up"] = False
    transport.nodes["s0n1"]["up"] = False
    for _ in range(3):
        await coord.check_once()
    assert shard_map(coord)["status"] == "DOWN"
    transport.nodes["s0n1"]["up"] = True
    await coord.check_once()
    assert shard_map(coord)["status"] == "OK"
    assert shard_map(coord)["primary"] == "10.0.0.1:7001"


async def test_dead_replica_removed_from_map():
    coord, transport = make()
    transport.nodes["s0n1"]["up"] = False
    for _ in range(3):
        await coord.check_once()
    assert shard_map(coord)["replicas"] == []
    assert shard_map(coord)["primary"] == "10.0.0.1:7000"


async def test_replica_following_wrong_primary_is_repointed():
    coord, transport = make()
    transport.nodes["s0n1"]["primary"] = "10.0.0.9:1234"
    await coord.check_once()
    assert transport.calls == [("replicaof", "s0n1", "s0n0", 1)]


async def test_cluster_endpoint():
    coord, _ = make()
    async with AsyncClient(transport=ASGITransport(app=create_coordinator_app(coord)), base_url="http://c") as client:
        body = (await client.get("/cluster")).json()
    assert body == coord.cluster_map()
