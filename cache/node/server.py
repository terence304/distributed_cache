import asyncio
import contextlib
import logging
import uuid
from typing import Any, Callable, Optional

from cache.node.commands import CommandHandler, is_write
from cache.node.replication import Backlog, ReplicaLink
from cache.protocol.resp import ProtocolError, RespError, RespParser, encode
from cache.storage.lru_store import LRUStore, now_ms

logger = logging.getLogger("cache.node")

READ_SIZE = 65536


class StaleEpochError(Exception):
    pass


def _new_repl_id() -> str:
    return uuid.uuid4().hex


class CacheNode:
    """A cache shard member: RESP data server, async primary->replica replication, optional HTTP admin API."""

    def __init__(
        self,
        node_id: str,
        shard_id: int,
        host: str,
        port: int,
        max_memory: int,
        role: str = "primary",
        primary_addr: Optional[tuple[str, int]] = None,
        admin_port: Optional[int] = None,
        backlog_size: int = 10_000,
        replica_queue_size: int = 10_000,
        expiry_interval: float = 0.1,
        clock: Callable[[], int] = now_ms,
    ):
        self.node_id = node_id
        self.shard_id = shard_id
        self.host = host
        self.port = port
        self.admin_port = admin_port
        self.role = role
        self.primary_addr = primary_addr
        self.epoch = 0
        self.store = LRUStore(max_memory, clock)
        self.handler = CommandHandler(self.store, clock)
        self.backlog = Backlog(backlog_size)
        self.repl_id = _new_repl_id()
        self.prev_repl_id: Optional[str] = None
        self.prev_offset = -1
        self.link_up = False
        self.full_syncs = 0
        self.partial_syncs = 0
        self._replica_queue_size = replica_queue_size
        self._expiry_interval = expiry_interval
        self._links: set[ReplicaLink] = set()
        self._client_tasks: set[asyncio.Task] = set()
        self._synced = False
        self._server: Optional[asyncio.base_events.Server] = None
        self._repl_task: Optional[asyncio.Task] = None
        self._expiry_task: Optional[asyncio.Task] = None
        self._admin = None
        self.log = logging.LoggerAdapter(logger, {"node": node_id})

    @property
    def offset(self) -> int:
        return self.backlog.offset

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, self.host, self.port)
        self.port = self._server.sockets[0].getsockname()[1]
        self._expiry_task = asyncio.create_task(self._active_expiry())
        if self.role == "replica":
            self._start_replication()
        if self.admin_port is not None:
            from cache.node.admin import AdminServer

            self._admin = AdminServer(self, self.host, self.admin_port)
            await self._admin.start()
            self.admin_port = self._admin.port
        self.log.info("node %s started on %s:%d as %s (shard %d)", self.node_id, self.host, self.port, self.role, self.shard_id)

    async def stop(self) -> None:
        if self._admin is not None:
            await self._admin.stop()
            self._admin = None
        for task in (self._repl_task, self._expiry_task):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        self._repl_task = self._expiry_task = None
        self.disconnect_replicas()
        if self._server is not None:
            self._server.close()
            for task in list(self._client_tasks):
                task.cancel()
            await asyncio.gather(*self._client_tasks, return_exceptions=True)
            await self._server.wait_closed()
            self._server = None

    def health(self) -> dict:
        return {
            "node_id": self.node_id,
            "shard": self.shard_id,
            "host": self.host,
            "port": self.port,
            "role": self.role,
            "epoch": self.epoch,
            "offset": self.offset,
            "repl_id": self.repl_id,
            "primary": f"{self.primary_addr[0]}:{self.primary_addr[1]}" if self.primary_addr else None,
            "link_up": self.link_up,
            "replicas": len(self._links),
        }

    def stats(self) -> dict:
        return {**self.store.stats(), "full_syncs": self.full_syncs, "partial_syncs": self.partial_syncs}

    def _check_epoch(self, epoch: int) -> None:
        if epoch < self.epoch:
            raise StaleEpochError(f"epoch {epoch} < current {self.epoch}")
        self.epoch = epoch

    async def promote(self, epoch: int) -> None:
        self._check_epoch(epoch)
        if self.role == "primary":
            return
        await self._stop_replication()
        self.prev_repl_id, self.prev_offset = self.repl_id, self.offset
        self.repl_id = _new_repl_id()
        self.role, self.primary_addr = "primary", None
        self.log.info("promoted to primary at offset %d (epoch %d)", self.offset, epoch)

    async def replicaof(self, host: str, port: int, epoch: int) -> None:
        self._check_epoch(epoch)
        if self.role == "replica" and self.primary_addr == (host, port):
            return
        await self._stop_replication()
        self.disconnect_replicas()
        self.role, self.primary_addr = "replica", (host, port)
        self._start_replication()
        self.log.info("now replica of %s:%d (epoch %d)", host, port, epoch)

    def disconnect_replicas(self) -> None:
        for link in list(self._links):
            link.drop()
        self._links.clear()

    async def _active_expiry(self) -> None:
        while True:
            await asyncio.sleep(self._expiry_interval)
            self.store.sweep()

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._client_tasks.add(task)
        parser = RespParser()
        try:
            while data := await reader.read(READ_SIZE):
                try:
                    frames = parser.feed(data)
                except ProtocolError as exc:
                    writer.write(encode(RespError(f"ERR Protocol error: {exc}")))
                    await writer.drain()
                    return
                out = []
                for frame in frames:
                    if not frame or not isinstance(frame, list) or not all(isinstance(a, bytes) for a in frame):
                        out.append(encode(RespError("ERR Protocol error: expected array of bulk strings")))
                    elif frame[0].upper() == b"SYNC":
                        writer.write(b"".join(out))
                        await self._serve_replica(frame, reader, writer)
                        return
                    else:
                        out.append(encode(self._dispatch(frame)))
                writer.write(b"".join(out))
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self._client_tasks.discard(task)
            writer.close()

    def _dispatch(self, frame: list[bytes]) -> Any:
        name = frame[0].upper()
        if name == b"ROLE":
            if self.role == "primary":
                return [b"primary", self.offset]
            host, port = self.primary_addr
            return [b"replica", host.encode(), port, b"connected" if self.link_up else b"connecting", self.offset]
        if self.role == "replica" and is_write(name):
            return RespError("READONLY You can't write against a read only replica.")
        reply, repl = self.handler.execute(frame)
        if repl is not None:
            self._propagate(repl)
        return reply

    def _propagate(self, cmd: list[bytes]) -> None:
        self.backlog.append(cmd)
        if not self._links:
            return
        data = encode(cmd)
        for link in list(self._links):
            if not link.push(data):
                self.log.warning("replica send queue overflow, dropping replica link")
                self._links.discard(link)
                link.drop()

    def _backlog_since(self, repl_id: str, offset: int) -> Optional[list[list[bytes]]]:
        if repl_id == self.repl_id or (repl_id == self.prev_repl_id and offset <= self.prev_offset):
            return self.backlog.since(offset)
        return None

    async def _serve_replica(self, frame: list[bytes], reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.role != "primary" or len(frame) != 3:
            writer.write(encode(RespError("ERR SYNC rejected: not a primary or bad arguments")))
            await writer.drain()
            return
        repl_id, offset = frame[1].decode(), int(frame[2])
        cmds = self._backlog_since(repl_id, offset)
        if cmds is not None:
            payload = [encode(f"CONTINUE {self.repl_id}"), *map(encode, cmds)]
            self.partial_syncs += 1
        else:
            snapshot = [
                [b"SET", k, v] + ([b"PXAT", str(exp).encode()] if exp is not None else [])
                for k, v, exp in self.store.items()
            ]
            payload = [encode(f"FULLRESYNC {self.repl_id} {self.offset}"), encode(len(snapshot)), *map(encode, snapshot)]
            self.full_syncs += 1
        link = ReplicaLink(writer, self._replica_queue_size)
        self._links.add(link)
        self.log.info("replica attached (%s resync from offset %d)", "partial" if cmds is not None else "full", offset)
        writer.write(b"".join(payload))
        eof = asyncio.create_task(reader.read(1))
        eof.add_done_callback(lambda _: link.drop())
        try:
            await link.run()
        finally:
            eof.cancel()
            self._links.discard(link)
            link.drop()

    def _start_replication(self) -> None:
        self._repl_task = asyncio.create_task(self._replicate_loop())

    async def _stop_replication(self) -> None:
        if self._repl_task is not None:
            self._repl_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._repl_task
            self._repl_task = None
        self.link_up = False

    async def _replicate_loop(self) -> None:
        backoff = 0.1
        while True:
            writer = None
            self._synced = False
            try:
                reader, writer = await asyncio.open_connection(*self.primary_addr)
                writer.write(encode([b"SYNC", self.repl_id.encode(), str(self.offset).encode()]))
                await writer.drain()
                await self._consume_stream(reader)
                self.log.info("primary closed replication link")
            except (OSError, ProtocolError, ValueError) as exc:
                self.log.info("replication link error: %s", exc)
            finally:
                self.link_up = False
                if writer is not None:
                    writer.close()
            if self._synced:
                backoff = 0.1
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 2.0)

    async def _consume_stream(self, reader: asyncio.StreamReader) -> None:
        parser = RespParser()
        state, pending = "handshake", 0
        while data := await reader.read(READ_SIZE):
            for frame in parser.feed(data):
                if state == "handshake":
                    if isinstance(frame, RespError) or not isinstance(frame, str):
                        raise ProtocolError(f"unexpected SYNC reply: {frame!r}")
                    parts = frame.split()
                    if parts[0] == "CONTINUE":
                        self.repl_id, state = parts[1], "stream"
                    elif parts[0] == "FULLRESYNC":
                        self.store.clear()
                        self.backlog.reset(int(parts[2]))
                        self.repl_id, state = parts[1], "count"
                    else:
                        raise ProtocolError(f"unexpected SYNC reply: {frame!r}")
                elif state == "count":
                    pending, state = frame, ("snapshot" if frame else "stream")
                elif state == "snapshot":
                    self.handler.execute(frame)
                    pending -= 1
                    if pending == 0:
                        state = "stream"
                else:
                    self.handler.execute(frame)
                    self.backlog.append(frame)
                if state == "stream" and not self.link_up:
                    self.link_up = self._synced = True
