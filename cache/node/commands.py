from typing import Any, Callable, Optional

from cache.protocol.resp import RespError
from cache.storage.lru_store import LRUStore

MAX_KEY_SIZE = 512
MAX_VALUE_SIZE = 1024 * 1024
MIN_TTL_MS = 1000
MAX_TTL_MS = 30 * 86_400_000

WRITE_COMMANDS = {b"SET", b"DEL", b"EXPIRE", b"PEXPIREAT"}

Result = tuple[Any, Optional[list[bytes]]]


def is_write(name: bytes) -> bool:
    return name.upper() in WRITE_COMMANDS


class _CommandError(Exception):
    pass


def _arity_error(name: bytes) -> RespError:
    return RespError(f"ERR wrong number of arguments for '{name.decode().lower()}' command")


def _to_int(raw: bytes) -> int:
    try:
        return int(raw)
    except ValueError:
        raise _CommandError("ERR value is not an integer or out of range") from None


def _ttl_to_ms(raw: bytes, unit_ms: int, command: str) -> int:
    ttl_ms = _to_int(raw) * unit_ms
    if not MIN_TTL_MS <= ttl_ms <= MAX_TTL_MS:
        raise _CommandError(f"ERR invalid expire time in '{command}' command")
    return ttl_ms


class CommandHandler:
    """Executes data commands against an LRUStore; writes also return their canonical replication form."""

    def __init__(self, store: LRUStore, clock: Callable[[], int]):
        self.store = store
        self._clock = clock
        self._commands: dict[bytes, tuple[Callable[[list[bytes]], Result], int, int]] = {
            b"PING": (self._ping, 0, 1),
            b"GET": (self._get, 1, 1),
            b"SET": (self._set, 2, 4),
            b"DEL": (self._del, 1, -1),
            b"EXPIRE": (self._expire, 2, 2),
            b"PEXPIREAT": (self._pexpireat, 2, 2),
            b"TTL": (self._ttl, 1, 1),
            b"PTTL": (self._pttl, 1, 1),
        }

    def execute(self, args: list[bytes]) -> Result:
        if not args:
            return RespError("ERR empty command"), None
        name = args[0].upper()
        spec = self._commands.get(name)
        if spec is None:
            return RespError(f"ERR unknown command '{args[0].decode(errors='replace')}'"), None
        fn, min_args, max_args = spec
        params = args[1:]
        if len(params) < min_args or (max_args >= 0 and len(params) > max_args):
            return _arity_error(name), None
        try:
            return fn(params)
        except _CommandError as exc:
            return RespError(str(exc)), None

    def _ping(self, params: list[bytes]) -> Result:
        return (params[0] if params else "PONG"), None

    def _get(self, params: list[bytes]) -> Result:
        return self.store.get(params[0]), None

    def _set(self, params: list[bytes]) -> Result:
        key, value, opts = params[0], params[1], params[2:]
        if len(key) > MAX_KEY_SIZE:
            raise _CommandError("ERR key too large")
        if len(value) > MAX_VALUE_SIZE:
            raise _CommandError("ERR value too large")
        expire_at = None
        if opts:
            if len(opts) != 2:
                raise _CommandError("ERR syntax error")
            opt = opts[0].upper()
            if opt == b"EX":
                expire_at = self._clock() + _ttl_to_ms(opts[1], 1000, "set")
            elif opt == b"PX":
                expire_at = self._clock() + _ttl_to_ms(opts[1], 1, "set")
            elif opt == b"PXAT":
                expire_at = _to_int(opts[1])
                if expire_at <= 0:
                    raise _CommandError("ERR invalid expire time in 'set' command")
            else:
                raise _CommandError("ERR syntax error")
        try:
            self.store.set(key, value, expire_at)
        except ValueError:
            raise _CommandError("ERR value too large") from None
        repl = [b"SET", key, value]
        if expire_at is not None:
            repl += [b"PXAT", str(expire_at).encode()]
        return "OK", repl

    def _del(self, params: list[bytes]) -> Result:
        deleted = sum(self.store.delete(k) for k in params)
        return deleted, ([b"DEL", *params] if deleted else None)

    def _expire_at(self, key: bytes, expire_at: int) -> Result:
        if not self.store.expire(key, expire_at):
            return 0, None
        return 1, [b"PEXPIREAT", key, str(expire_at).encode()]

    def _expire(self, params: list[bytes]) -> Result:
        return self._expire_at(params[0], self._clock() + _ttl_to_ms(params[1], 1000, "expire"))

    def _pexpireat(self, params: list[bytes]) -> Result:
        return self._expire_at(params[0], _to_int(params[1]))

    def _ttl(self, params: list[bytes]) -> Result:
        ms = self.store.ttl_ms(params[0])
        return (ms if ms < 0 else (ms + 999) // 1000), None

    def _pttl(self, params: list[bytes]) -> Result:
        return self.store.ttl_ms(params[0]), None
