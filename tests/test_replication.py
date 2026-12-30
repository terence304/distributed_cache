import pytest

from cache.node.replication import Backlog
from cache.node.server import StaleEpochError
from cache.protocol.resp import RespError, encode
from tests.conftest import RawConn, eventually


class TestBacklog:
    def test_offsets_are_monotonic(self):
        backlog = Backlog(10)
        assert backlog.offset == 0
        assert backlog.append([b"a"]) == 1
        assert backlog.append([b"b"]) == 2

    def test_since_returns_missing_tail(self):
        backlog = Backlog(10)
        for c in (b"a", b"b", b"c"):
            backlog.append([c])
        assert backlog.since(1) == [[b"b"], [b"c"]]
        assert backlog.since(3) == []
        assert backlog.since(0) == [[b"a"], [b"b"], [b"c"]]

    def test_since_returns_none_when_overrun_or_ahead(self):
        backlog = Backlog(2)
        for c in (b"a", b"b", b"c"):
            backlog.append([c])
        assert backlog.since(0) is None
        assert backlog.since(1) == [[b"b"], [b"c"]]
        assert backlog.since(2) == [[b"c"]]
        assert backlog.since(5) is None

    def test_reset(self):
        backlog = Backlog(10)
        backlog.append([b"a"])
        backlog.reset(42)
        assert backlog.offset == 42
        assert backlog.since(42) == []
        assert backlog.since(41) is None


async def start_pair(make_node, **kwargs):
    primary = await make_node(node_id="p", **kwargs)
    replica = await make_node(node_id="r", role="replica", primary_addr=("127.0.0.1", primary.port), **kwargs)
    await eventually(lambda: replica.link_up)
    return primary, replica


async def test_writes_reach_replica(make_node):
    primary, replica = await start_pair(make_node)
    p = await RawConn.open(primary.port)
    r = await RawConn.open(replica.port)
    await p.call("SET", "k", "v")
    await eventually(lambda: replica.store.get(b"k") == b"v")
    assert await r.call("GET", "k") == b"v"
    await p.call("DEL", "k")
    await eventually(lambda: replica.store.get(b"k") is None)
    await eventually(lambda: replica.offset == primary.offset)
    await p.close(), await r.close()


async def test_existing_data_arrives_via_full_sync(make_node):
    primary = await make_node(node_id="p")
    p = await RawConn.open(primary.port)
    for i in range(20):
        await p.call("SET", f"k{i}", "v", "EX", "100")
    replica = await make_node(node_id="r", role="replica", primary_addr=("127.0.0.1", primary.port))
    await eventually(lambda: len(replica.store) == 20)
    assert primary.full_syncs == 1
    assert replica.offset == primary.offset
    assert abs(replica.store.ttl_ms(b"k0") - primary.store.ttl_ms(b"k0")) < 200
    await p.close()


async def test_ttl_replicated_as_absolute_time(make_node):
    primary, replica = await start_pair(make_node)
    p = await RawConn.open(primary.port)
    await p.call("SET", "k", "v", "EX", "60")
    await p.call("SET", "j", "v")
    await p.call("EXPIRE", "j", "30")
    await eventually(lambda: replica.offset == primary.offset)
    assert abs(replica.store.ttl_ms(b"k") - primary.store.ttl_ms(b"k")) < 200
    assert 29_000 < replica.store.ttl_ms(b"j") <= 30_000
    await p.close()


async def test_replica_rejects_client_writes(make_node):
    _, replica = await start_pair(make_node)
    r = await RawConn.open(replica.port)
    reply = await r.call("SET", "k", "v")
    assert isinstance(reply, RespError) and str(reply).startswith("READONLY")
    await r.close()


async def test_partial_resync_after_disconnect(make_node):
    primary, replica = await start_pair(make_node)
    p = await RawConn.open(primary.port)
    await p.call("SET", "a", "1")
    await eventually(lambda: replica.offset == primary.offset)
    primary.disconnect_replicas()
    await p.call("SET", "b", "2")
    await eventually(lambda: replica.store.get(b"b") == b"2")
    assert primary.full_syncs == 1
    assert primary.partial_syncs == 1
    await p.close()


async def test_full_resync_when_backlog_overrun(make_node):
    primary, replica = await start_pair(make_node, backlog_size=5)
    p = await RawConn.open(primary.port)
    await p.call("SET", "a", "1")
    await eventually(lambda: replica.offset == primary.offset)
    primary.disconnect_replicas()
    await p.send_raw(b"".join(encode([b"SET", f"k{i}".encode(), b"v"]) for i in range(10)))
    await p.read_replies(10)
    await eventually(lambda: replica.store.get(b"k9") == b"v" and replica.offset == primary.offset)
    assert primary.full_syncs == 2
    assert len(replica.store) == 11
    await p.close()


async def test_promote_makes_replica_writable(make_node):
    primary, replica = await start_pair(make_node)
    old_id = replica.repl_id
    await replica.promote(epoch=1)
    assert replica.role == "primary" and replica.epoch == 1
    assert replica.repl_id != old_id
    r = await RawConn.open(replica.port)
    assert await r.call("SET", "k", "v") == "OK"
    await r.close()


async def test_stale_epoch_is_rejected(make_node):
    primary, replica = await start_pair(make_node)
    await replica.promote(epoch=5)
    with pytest.raises(StaleEpochError):
        await replica.replicaof("127.0.0.1", primary.port, epoch=4)
    assert replica.role == "primary"


async def test_sibling_replica_partially_resyncs_from_promoted_replica(make_node):
    primary = await make_node(node_id="p")
    r1 = await make_node(node_id="r1", role="replica", primary_addr=("127.0.0.1", primary.port))
    r2 = await make_node(node_id="r2", role="replica", primary_addr=("127.0.0.1", primary.port))
    p = await RawConn.open(primary.port)
    await p.call("SET", "a", "1")
    await eventually(lambda: r1.offset == r2.offset == primary.offset)
    await primary.stop()
    await r1.promote(epoch=1)
    await r2.replicaof("127.0.0.1", r1.port, epoch=1)
    await eventually(lambda: r2.link_up)
    assert r1.partial_syncs == 1 and r1.full_syncs == 0
    c = await RawConn.open(r1.port)
    await c.call("SET", "b", "2")
    await eventually(lambda: r2.store.get(b"b") == b"2")
    await c.close()


async def test_diverged_old_primary_full_resyncs_and_drops_lost_writes(make_node):
    primary, replica = await start_pair(make_node)
    p = await RawConn.open(primary.port)
    await p.call("SET", "a", "1")
    await eventually(lambda: replica.offset == primary.offset)
    await replica.promote(epoch=1)
    await p.call("SET", "lost", "x")
    await primary.replicaof("127.0.0.1", replica.port, epoch=1)
    await eventually(lambda: primary.link_up)
    assert replica.full_syncs == 1
    assert primary.store.get(b"lost") is None
    assert primary.store.get(b"a") == b"1"
    await p.close()


async def test_slow_replica_is_dropped_when_queue_overflows(make_node):
    primary, replica = await start_pair(make_node, replica_queue_size=1)
    link = next(iter(primary._links))
    link.pause()
    p = await RawConn.open(primary.port)
    await p.send_raw(b"".join(encode([b"SET", f"k{i}".encode(), b"v"]) for i in range(5)))
    await p.read_replies(5)
    assert link not in primary._links
    await eventually(lambda: replica.store.get(b"k4") == b"v")
    assert primary.full_syncs == 1
    assert primary.partial_syncs == 1
    await p.close()
