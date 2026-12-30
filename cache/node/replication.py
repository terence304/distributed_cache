import asyncio
from collections import deque
from typing import Optional


class Backlog:
    def __init__(self, capacity: int):
        self._entries: deque[tuple[int, list[bytes]]] = deque(maxlen=capacity)
        self.offset = 0

    def append(self, cmd: list[bytes]) -> int:
        self.offset += 1
        self._entries.append((self.offset, cmd))
        return self.offset

    def since(self, offset: int) -> Optional[list[list[bytes]]]:
        if offset > self.offset:
            return None
        if offset == self.offset:
            return []
        oldest = self._entries[0][0] if self._entries else self.offset + 1
        if offset + 1 < oldest:
            return None
        return [cmd for off, cmd in self._entries if off > offset]

    def reset(self, offset: int) -> None:
        self._entries.clear()
        self.offset = offset


class ReplicaLink:
    """Primary-side stream to one replica with a bounded send queue."""

    def __init__(self, writer: asyncio.StreamWriter, maxsize: int):
        self.writer = writer
        self.dropped = False
        self._queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize)
        self._resume = asyncio.Event()
        self._resume.set()

    def push(self, data: bytes) -> bool:
        try:
            self._queue.put_nowait(data)
            return True
        except asyncio.QueueFull:
            return False

    def pause(self) -> None:
        self._resume.clear()

    def drop(self) -> None:
        if self.dropped:
            return
        self.dropped = True
        self._resume.set()
        self.push(b"")
        self.writer.close()

    async def run(self) -> None:
        while not self.dropped:
            data = await self._queue.get()
            await self._resume.wait()
            if self.dropped:
                return
            chunks = [data]
            while not self._queue.empty():
                chunks.append(self._queue.get_nowait())
            self.writer.write(b"".join(chunks))
            await self.writer.drain()
