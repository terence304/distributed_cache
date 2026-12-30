from typing import Any

MAX_BULK_LEN = 512 * 1024 * 1024
MAX_ARRAY_LEN = 1024 * 1024


class ProtocolError(Exception):
    pass


class RespError:
    __slots__ = ("message",)

    def __init__(self, message: str):
        self.message = message

    def __eq__(self, other: object) -> bool:
        return isinstance(other, RespError) and other.message == self.message

    def __hash__(self) -> int:
        return hash(self.message)

    def __str__(self) -> str:
        return self.message

    def __repr__(self) -> str:
        return f"RespError({self.message!r})"


def encode(value: Any) -> bytes:
    if isinstance(value, str):
        return b"+" + value.encode() + b"\r\n"
    if isinstance(value, RespError):
        return b"-" + value.message.encode() + b"\r\n"
    if isinstance(value, int) and not isinstance(value, bool):
        return b":%d\r\n" % value
    if isinstance(value, (bytes, bytearray)):
        return b"$%d\r\n%s\r\n" % (len(value), value)
    if value is None:
        return b"$-1\r\n"
    if isinstance(value, (list, tuple)):
        return b"*%d\r\n" % len(value) + b"".join(encode(v) for v in value)
    raise TypeError(f"cannot RESP-encode {type(value).__name__}")


class _Incomplete(Exception):
    pass


class RespParser:
    def __init__(self):
        self._buf = bytearray()

    def feed(self, data: bytes) -> list:
        self._buf += data
        frames = []
        pos = 0
        while pos < len(self._buf):
            try:
                value, pos = self._parse(pos)
            except _Incomplete:
                break
            frames.append(value)
        del self._buf[:pos]
        return frames

    def _line(self, pos: int) -> tuple[bytes, int]:
        end = self._buf.find(b"\r\n", pos)
        if end < 0:
            raise _Incomplete
        return bytes(self._buf[pos:end]), end + 2

    def _int(self, raw: bytes) -> int:
        try:
            return int(raw)
        except ValueError:
            raise ProtocolError(f"invalid integer: {raw!r}") from None

    def _parse(self, pos: int) -> tuple[Any, int]:
        kind = self._buf[pos : pos + 1]
        line, nxt = self._line(pos + 1)
        if kind == b"+":
            return line.decode(), nxt
        if kind == b"-":
            return RespError(line.decode()), nxt
        if kind == b":":
            return self._int(line), nxt
        if kind == b"$":
            n = self._int(line)
            if n == -1:
                return None, nxt
            if n < 0 or n > MAX_BULK_LEN:
                raise ProtocolError(f"invalid bulk length {n}")
            if len(self._buf) < nxt + n + 2:
                raise _Incomplete
            if self._buf[nxt + n : nxt + n + 2] != b"\r\n":
                raise ProtocolError("bulk string not terminated by CRLF")
            return bytes(self._buf[nxt : nxt + n]), nxt + n + 2
        if kind == b"*":
            n = self._int(line)
            if n == -1:
                return None, nxt
            if n < 0 or n > MAX_ARRAY_LEN:
                raise ProtocolError(f"invalid array length {n}")
            items = []
            for _ in range(n):
                item, nxt = self._parse(nxt)
                items.append(item)
            return items, nxt
        raise ProtocolError(f"unknown RESP type byte {kind!r}")
