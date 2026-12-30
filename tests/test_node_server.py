import asyncio

from cache.protocol.resp import RespError, encode
from tests.conftest import RawConn


async def test_commands_over_tcp(make_node):
    node = await make_node()
    conn = await RawConn.open(node.port)
    assert await conn.call("PING") == "PONG"
    assert await conn.call("SET", "k", "v", "EX", "100") == "OK"
    assert await conn.call("GET", "k") == b"v"
    assert await conn.call("TTL", "k") == 100
    assert await conn.call("DEL", "k") == 1
    assert await conn.call("GET", "k") is None
    await conn.close()


async def test_pipelined_commands(make_node):
    node = await make_node()
    conn = await RawConn.open(node.port)
    await conn.send_raw(b"".join(encode([b"SET", f"k{i}".encode(), b"v"]) for i in range(50)) + encode([b"GET", b"k49"]))
    replies = await conn.read_replies(51)
    assert replies[:50] == ["OK"] * 50
    assert replies[50] == b"v"
    await conn.close()


async def test_error_reply_keeps_connection_open(make_node):
    node = await make_node()
    conn = await RawConn.open(node.port)
    reply = await conn.call("NOPE")
    assert isinstance(reply, RespError)
    assert await conn.call("PING") == "PONG"
    await conn.close()


async def test_malformed_input_closes_only_that_connection(make_node):
    node = await make_node()
    bad = await RawConn.open(node.port)
    await bad.send_raw(b"?garbage\r\n")
    reply = (await bad.read_replies(1))[0]
    assert isinstance(reply, RespError) and "Protocol error" in str(reply)
    good = await RawConn.open(node.port)
    assert await good.call("PING") == "PONG"
    await good.close()


async def test_active_expiry_removes_unread_keys(make_node):
    node = await make_node(expiry_interval=0.02)
    conn = await RawConn.open(node.port)
    for i in range(10):
        await conn.call("SET", f"k{i}", "v", "PX", "1000")
    assert len(node.store) == 10
    await asyncio.sleep(1.2)
    assert len(node.store) == 0
    await conn.close()


async def test_role_and_health(make_node):
    node = await make_node(node_id="a", shard_id=3)
    conn = await RawConn.open(node.port)
    await conn.call("SET", "k", "v")
    assert await conn.call("ROLE") == [b"primary", 1]
    health = node.health()
    assert health["node_id"] == "a" and health["shard"] == 3
    assert health["role"] == "primary" and health["offset"] == 1 and health["epoch"] == 0
    assert node.stats()["keys"] == 1
    await conn.close()
