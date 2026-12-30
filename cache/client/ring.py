import bisect
import hashlib
from typing import Hashable, Iterable


def _hash(data: bytes) -> int:
    return int.from_bytes(hashlib.md5(data).digest()[:8], "big")


class HashRing:
    """Consistent-hash ring mapping keys to shard IDs (not hosts), with virtual nodes per shard."""

    def __init__(self, shard_ids: Iterable[Hashable], vnodes: int = 128):
        points = sorted((_hash(f"shard-{sid}#{v}".encode()), sid) for sid in shard_ids for v in range(vnodes))
        self._hashes = [h for h, _ in points]
        self._shards = [sid for _, sid in points]

    def lookup(self, key: bytes) -> Hashable:
        idx = bisect.bisect(self._hashes, _hash(key))
        return self._shards[idx % len(self._shards)]
