from cache.storage.lru_store import LRUStore


def make_store(clock):
    return LRUStore(max_memory=1_000_000, clock=clock)


def test_key_expires_lazily_on_get(clock):
    store = make_store(clock)
    store.set(b"k", b"v", expire_at_ms=clock() + 1000)
    clock.advance(999)
    assert store.get(b"k") == b"v"
    clock.advance(1)
    assert store.get(b"k") is None
    assert store.expirations == 1
    assert len(store) == 0
    assert store.used_memory == 0


def test_ttl_ms_reports_missing_no_ttl_and_remaining(clock):
    store = make_store(clock)
    assert store.ttl_ms(b"missing") == -2
    store.set(b"forever", b"v")
    assert store.ttl_ms(b"forever") == -1
    store.set(b"k", b"v", expire_at_ms=clock() + 5000)
    clock.advance(2000)
    assert store.ttl_ms(b"k") == 3000
    clock.advance(3000)
    assert store.ttl_ms(b"k") == -2


def test_expire_sets_ttl_on_existing_key_only(clock):
    store = make_store(clock)
    assert store.expire(b"missing", clock() + 1000) is False
    store.set(b"k", b"v")
    assert store.expire(b"k", clock() + 1000) is True
    clock.advance(1000)
    assert store.get(b"k") is None


def test_overwrite_without_ttl_clears_ttl(clock):
    store = make_store(clock)
    store.set(b"k", b"v", expire_at_ms=clock() + 1000)
    store.set(b"k", b"v2")
    clock.advance(5000)
    assert store.get(b"k") == b"v2"
    assert store.ttl_ms(b"k") == -1


def test_delete_of_expired_key_returns_false(clock):
    store = make_store(clock)
    store.set(b"k", b"v", expire_at_ms=clock() + 10)
    clock.advance(10)
    assert store.delete(b"k") is False


def test_sweep_removes_expired_keys_that_are_never_read(clock):
    store = make_store(clock)
    for i in range(100):
        store.set(f"tmp{i}".encode(), b"v", expire_at_ms=clock() + 100)
    for i in range(10):
        store.set(f"live{i}".encode(), b"v", expire_at_ms=clock() + 60_000)
    store.set(b"forever", b"v")
    clock.advance(100)
    removed = store.sweep()
    assert removed == 100
    assert len(store) == 11
    assert store.expirations == 100


def test_sweep_does_not_touch_live_keys(clock):
    store = make_store(clock)
    for i in range(50):
        store.set(f"k{i}".encode(), b"v", expire_at_ms=clock() + 60_000)
    assert store.sweep() == 0
    assert len(store) == 50


def test_items_skips_expired_entries(clock):
    store = make_store(clock)
    store.set(b"a", b"1")
    store.set(b"b", b"2", expire_at_ms=clock() + 10)
    store.set(b"c", b"3", expire_at_ms=clock() + 1000)
    clock.advance(10)
    assert sorted(store.items()) == [(b"a", b"1", None), (b"c", b"3", clock() + 990)]
