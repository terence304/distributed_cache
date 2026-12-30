import pytest

from cache.storage.lru_store import ENTRY_OVERHEAD, LRUStore


def entry_size(key: bytes, value: bytes) -> int:
    return len(key) + len(value) + ENTRY_OVERHEAD


def test_get_missing_returns_none():
    store = LRUStore(max_memory=10_000)
    assert store.get(b"missing") is None


def test_set_then_get_round_trip():
    store = LRUStore(max_memory=10_000)
    store.set(b"k", b"v")
    assert store.get(b"k") == b"v"
    assert len(store) == 1


def test_overwrite_replaces_value_and_updates_memory():
    store = LRUStore(max_memory=10_000)
    store.set(b"k", b"short")
    store.set(b"k", b"a much longer value")
    assert store.get(b"k") == b"a much longer value"
    assert store.used_memory == entry_size(b"k", b"a much longer value")
    assert len(store) == 1


def test_delete_removes_key_and_frees_memory():
    store = LRUStore(max_memory=10_000)
    store.set(b"k", b"v")
    assert store.delete(b"k") is True
    assert store.get(b"k") is None
    assert store.used_memory == 0
    assert store.delete(b"k") is False


def test_evicts_least_recently_used_when_over_budget():
    size = entry_size(b"k1", b"v")
    store = LRUStore(max_memory=size * 3)
    store.set(b"k1", b"v")
    store.set(b"k2", b"v")
    store.set(b"k3", b"v")
    store.set(b"k4", b"v")
    assert store.get(b"k1") is None
    assert [store.get(k) for k in (b"k2", b"k3", b"k4")] == [b"v"] * 3
    assert store.evictions == 1


def test_get_promotes_key_to_most_recently_used():
    size = entry_size(b"k1", b"v")
    store = LRUStore(max_memory=size * 3)
    store.set(b"k1", b"v")
    store.set(b"k2", b"v")
    store.set(b"k3", b"v")
    store.get(b"k1")
    store.set(b"k4", b"v")
    assert store.get(b"k1") == b"v"
    assert store.get(b"k2") is None


def test_set_overwrite_promotes_key():
    size = entry_size(b"k1", b"v")
    store = LRUStore(max_memory=size * 2)
    store.set(b"k1", b"v")
    store.set(b"k2", b"v")
    store.set(b"k1", b"w")
    store.set(b"k3", b"v")
    assert store.get(b"k1") == b"w"
    assert store.get(b"k2") is None


def test_large_write_evicts_multiple_entries():
    small = entry_size(b"k1", b"v")
    store = LRUStore(max_memory=small * 4)
    for i in range(4):
        store.set(f"k{i}".encode(), b"v")
    big_value = b"x" * (small * 2)
    store.set(b"big", big_value)
    assert store.get(b"big") == big_value
    assert store.used_memory <= store.max_memory
    assert store.evictions >= 2
    assert store.get(b"k0") is None and store.get(b"k1") is None


def test_entry_larger_than_budget_is_rejected_without_eviction():
    store = LRUStore(max_memory=500)
    store.set(b"keep", b"v")
    with pytest.raises(ValueError):
        store.set(b"huge", b"x" * 1000)
    assert store.get(b"keep") == b"v"
    assert store.evictions == 0


def test_hit_and_miss_counters():
    store = LRUStore(max_memory=10_000)
    store.set(b"k", b"v")
    store.get(b"k")
    store.get(b"k")
    store.get(b"nope")
    stats = store.stats()
    assert stats["hits"] == 2
    assert stats["misses"] == 1
    assert stats["keys"] == 1
    assert stats["used_memory"] == store.used_memory
    assert stats["max_memory"] == 10_000
