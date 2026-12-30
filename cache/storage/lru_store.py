import random
import time
from collections import OrderedDict
from typing import Callable, Iterator, Optional

ENTRY_OVERHEAD = 100


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class _SampleSet:
    def __init__(self):
        self._items: list[bytes] = []
        self._pos: dict[bytes, int] = {}

    def __len__(self) -> int:
        return len(self._items)

    def add(self, key: bytes) -> None:
        if key not in self._pos:
            self._pos[key] = len(self._items)
            self._items.append(key)

    def discard(self, key: bytes) -> None:
        idx = self._pos.pop(key, None)
        if idx is None:
            return
        last = self._items.pop()
        if idx < len(self._items):
            self._items[idx] = last
            self._pos[last] = idx

    def sample(self, k: int) -> list[bytes]:
        return random.sample(self._items, min(k, len(self._items)))


class LRUStore:
    """In-memory key-value store with a memory budget, LRU eviction, and lazy + active TTL expiry."""

    def __init__(self, max_memory: int, clock: Callable[[], int] = now_ms):
        self.max_memory = max_memory
        self._clock = clock
        self._data: "OrderedDict[bytes, tuple[bytes, Optional[int]]]" = OrderedDict()
        self._ttl_keys = _SampleSet()
        self.used_memory = 0
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.expirations = 0

    def __len__(self) -> int:
        return len(self._data)

    @staticmethod
    def _size(key: bytes, value: bytes) -> int:
        return len(key) + len(value) + ENTRY_OVERHEAD

    def _remove(self, key: bytes) -> None:
        value, _ = self._data.pop(key)
        self._ttl_keys.discard(key)
        self.used_memory -= self._size(key, value)

    def _live(self, key: bytes) -> Optional[tuple[bytes, Optional[int]]]:
        entry = self._data.get(key)
        if entry is None:
            return None
        if entry[1] is not None and entry[1] <= self._clock():
            self._remove(key)
            self.expirations += 1
            return None
        return entry

    def set(self, key: bytes, value: bytes, expire_at_ms: Optional[int] = None) -> None:
        size = self._size(key, value)
        if size > self.max_memory:
            raise ValueError("value too large")
        if key in self._data:
            self._remove(key)
        self._data[key] = (value, expire_at_ms)
        self.used_memory += size
        if expire_at_ms is not None:
            self._ttl_keys.add(key)
        while self.used_memory > self.max_memory:
            self._remove(next(iter(self._data)))
            self.evictions += 1

    def get(self, key: bytes) -> Optional[bytes]:
        entry = self._live(key)
        if entry is None:
            self.misses += 1
            return None
        self._data.move_to_end(key)
        self.hits += 1
        return entry[0]

    def delete(self, key: bytes) -> bool:
        if self._live(key) is None:
            return False
        self._remove(key)
        return True

    def expire(self, key: bytes, expire_at_ms: int) -> bool:
        entry = self._live(key)
        if entry is None:
            return False
        self._data[key] = (entry[0], expire_at_ms)
        self._ttl_keys.add(key)
        return True

    def ttl_ms(self, key: bytes) -> int:
        entry = self._live(key)
        if entry is None:
            return -2
        if entry[1] is None:
            return -1
        return entry[1] - self._clock()

    def sweep(self, sample: int = 20, threshold: float = 0.25, max_rounds: int = 100) -> int:
        removed = 0
        for _ in range(max_rounds):
            keys = self._ttl_keys.sample(sample)
            if not keys:
                break
            now = self._clock()
            expired = [k for k in keys if self._data[k][1] <= now]
            for k in expired:
                self._remove(k)
            self.expirations += len(expired)
            removed += len(expired)
            if len(expired) <= threshold * len(keys):
                break
        return removed

    def items(self) -> Iterator[tuple[bytes, bytes, Optional[int]]]:
        now = self._clock()
        for key, (value, expire_at) in list(self._data.items()):
            if expire_at is None or expire_at > now:
                yield key, value, expire_at

    def clear(self) -> None:
        self._data.clear()
        self._ttl_keys = _SampleSet()
        self.used_memory = 0

    def stats(self) -> dict:
        return {
            "keys": len(self._data),
            "used_memory": self.used_memory,
            "max_memory": self.max_memory,
            "hits": self.hits,
            "misses": self.misses,
            "evictions": self.evictions,
            "expirations": self.expirations,
        }
