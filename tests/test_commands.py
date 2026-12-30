import pytest

from cache.node.commands import MAX_KEY_SIZE, MAX_VALUE_SIZE, CommandHandler, is_write
from cache.protocol.resp import RespError
from cache.storage.lru_store import LRUStore

DAY_MS = 86_400_000


@pytest.fixture
def handler(clock):
    return CommandHandler(LRUStore(max_memory=10_000_000, clock=clock), clock)


def run(handler, *args):
    return handler.execute([a if isinstance(a, bytes) else str(a).encode() for a in args])


def test_ping(handler):
    assert run(handler, "PING") == ("PONG", None)
    assert run(handler, "ping", "hi") == (b"hi", None)


def test_set_get_is_case_insensitive(handler):
    assert run(handler, "set", "k", "v") == ("OK", [b"SET", b"k", b"v"])
    assert run(handler, "GET", "k") == (b"v", None)
    assert run(handler, "GET", "missing") == (None, None)


def test_set_with_ex_replicates_absolute_expiry(handler, clock):
    reply, repl = run(handler, "SET", "k", "v", "EX", "60")
    assert reply == "OK"
    assert repl == [b"SET", b"k", b"v", b"PXAT", str(clock() + 60_000).encode()]
    clock.advance(60_000)
    assert run(handler, "GET", "k") == (None, None)


def test_set_with_px(handler, clock):
    _, repl = run(handler, "SET", "k", "v", "px", "1500")
    assert repl[-1] == str(clock() + 1500).encode()


def test_set_with_pxat_applies_absolute_expiry(handler, clock):
    at = clock() + 5000
    assert run(handler, "SET", "k", "v", "PXAT", at) == ("OK", [b"SET", b"k", b"v", b"PXAT", str(at).encode()])
    assert run(handler, "TTL", "k") == (5, None)


@pytest.mark.parametrize("opt, val", [("EX", "0"), ("EX", "-1"), ("PX", "999"), ("EX", str(31 * 86400)), ("EX", "abc")])
def test_set_rejects_ttl_outside_range(handler, opt, val):
    reply, repl = run(handler, "SET", "k", "v", opt, val)
    assert isinstance(reply, RespError) and repl is None
    assert run(handler, "GET", "k") == (None, None)


def test_set_rejects_unknown_option(handler):
    reply, _ = run(handler, "SET", "k", "v", "NX")
    assert reply == RespError("ERR syntax error")


def test_key_and_value_size_limits(handler):
    reply, _ = run(handler, "SET", b"k" * (MAX_KEY_SIZE + 1), "v")
    assert isinstance(reply, RespError)
    reply, _ = run(handler, "SET", "k", b"v" * (MAX_VALUE_SIZE + 1))
    assert isinstance(reply, RespError)
    assert run(handler, "SET", b"k" * MAX_KEY_SIZE, b"v" * MAX_VALUE_SIZE)[0] == "OK"


def test_value_larger_than_memory_budget(clock):
    handler = CommandHandler(LRUStore(max_memory=200, clock=clock), clock)
    reply, repl = run(handler, "SET", "k", b"v" * 500)
    assert reply == RespError("ERR value too large") and repl is None


def test_del_counts_and_replicates_only_when_something_deleted(handler):
    run(handler, "SET", "a", "1")
    run(handler, "SET", "b", "2")
    assert run(handler, "DEL", "a", "b", "c") == (2, [b"DEL", b"a", b"b", b"c"])
    assert run(handler, "DEL", "a") == (0, None)


def test_expire_and_ttl(handler, clock):
    assert run(handler, "EXPIRE", "k", "10") == (0, None)
    run(handler, "SET", "k", "v")
    assert run(handler, "TTL", "k") == (-1, None)
    reply, repl = run(handler, "EXPIRE", "k", "10")
    assert reply == 1
    assert repl == [b"PEXPIREAT", b"k", str(clock() + 10_000).encode()]
    clock.advance(2500)
    assert run(handler, "TTL", "k") == (8, None)
    assert run(handler, "TTL", "missing") == (-2, None)


def test_pexpireat(handler, clock):
    run(handler, "SET", "k", "v")
    at = clock() + 3000
    assert run(handler, "PEXPIREAT", "k", at) == (1, [b"PEXPIREAT", b"k", str(at).encode()])
    assert run(handler, "PTTL", "k") == (3000, None)


def test_expire_rejects_out_of_range_ttl(handler):
    run(handler, "SET", "k", "v")
    reply, _ = run(handler, "EXPIRE", "k", "0")
    assert isinstance(reply, RespError)


@pytest.mark.parametrize("args", [("GET",), ("SET", "k"), ("DEL",), ("EXPIRE", "k"), ("TTL",), ("GET", "a", "b")])
def test_wrong_arity(handler, args):
    reply, _ = run(handler, *args)
    assert isinstance(reply, RespError) and "wrong number of arguments" in str(reply)


def test_unknown_command(handler):
    reply, _ = run(handler, "FLUSHALL")
    assert isinstance(reply, RespError) and "unknown command" in str(reply)


def test_is_write():
    assert is_write(b"set") and is_write(b"DEL") and is_write(b"EXPIRE") and is_write(b"PEXPIREAT")
    assert not is_write(b"GET") and not is_write(b"TTL")
