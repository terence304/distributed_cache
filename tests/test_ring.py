from collections import Counter

from cache.client.ring import HashRing

KEYS = [f"user:{i}".encode() for i in range(100_000)]


def test_lookup_is_deterministic():
    a, b = HashRing([0, 1, 2]), HashRing([2, 1, 0])
    assert all(a.lookup(k) == b.lookup(k) for k in KEYS[:1000])


def test_keys_spread_evenly_across_shards():
    ring = HashRing([0, 1, 2])
    counts = Counter(ring.lookup(k) for k in KEYS)
    mean = len(KEYS) / 3
    assert set(counts) == {0, 1, 2}
    assert all(abs(c - mean) / mean < 0.10 for c in counts.values()), counts


def test_adding_a_shard_remaps_about_one_nth_of_keys():
    before, after = HashRing([0, 1, 2]), HashRing([0, 1, 2, 3])
    moved = [k for k in KEYS if before.lookup(k) != after.lookup(k)]
    assert 0.15 < len(moved) / len(KEYS) < 0.35
    assert all(after.lookup(k) == 3 for k in moved)
