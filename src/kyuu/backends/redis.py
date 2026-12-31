from __future__ import annotations

import asyncio
import threading
from collections.abc import Awaitable
from typing import Any, cast
from weakref import WeakKeyDictionary

from ..errors import ConfigError
from .base import Backend, DeadLetter, Delivery, Stats

try:
    import redis
    import redis.asyncio
    from redis.exceptions import ResponseError
except ImportError as exc:
    raise ConfigError(
        "the Redis backend needs an extra package: pip install 'kyuu[redis]'"
    ) from exc

GROUP = "kyuu"
DEAD_LIMIT = 10_000

# All timestamps come from the Redis clock, so clock skew between machines does not matter.
_NOW = """
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
"""

# KEYS: ready, delayed. ARGV: payload, delay_ms
_ENQUEUE = (
    _NOW
    + """
if tonumber(ARGV[2]) > 0 then
  redis.call('ZADD', KEYS[2], now + ARGV[2], ARGV[1])
else
  redis.call('XADD', KEYS[1], '*', 'p', ARGV[1])
end
"""
)

# Moves due delayed payloads to the stream, then takes over expired leases.
# KEYS: ready, delayed. ARGV: group, consumer, lease_ms, limit
_PREPARE = (
    _NOW
    + """
for _, p in ipairs(redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now, 'LIMIT', 0, 100)) do
  redis.call('XADD', KEYS[1], '*', 'p', p)
  redis.call('ZREM', KEYS[2], p)
end
local out, cursor, limit = {}, '0-0', tonumber(ARGV[4])
for _ = 1, 20 do
  local r = redis.call('XAUTOCLAIM', KEYS[1], ARGV[1], ARGV[2], ARGV[3], cursor,
                       'COUNT', limit - #out)
  for _, e in ipairs(r[2]) do
    if e and e[2] then
      local pending = redis.call('XPENDING', KEYS[1], ARGV[1], e[1], e[1], 1)
      out[#out + 1] = {e[1], e[2][2], pending[1][4]}
    end
  end
  cursor = r[1]
  if cursor == '0-0' or #out >= limit then break end
end
return out
"""
)

_OWNED = """
local function owned(id)
  local pending = redis.call('XPENDING', KEYS[1], ARGV[1], id, id, 1)
  return pending[1] and pending[1][2] == ARGV[2]
end
"""

# KEYS: ready. ARGV: group, consumer, ids...
_EXTEND = (
    _OWNED
    + """
for i = 3, #ARGV do
  if owned(ARGV[i]) then
    redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[i], 'JUSTID')
  end
end
"""
)

# KEYS: ready, delayed. ARGV: group, consumer, id, payload, delay_ms
_RETRY = (
    _OWNED
    + _NOW
    + """
if not owned(ARGV[3]) then return 0 end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[3])
redis.call('XDEL', KEYS[1], ARGV[3])
if tonumber(ARGV[5]) > 0 then
  redis.call('ZADD', KEYS[2], now + ARGV[5], ARGV[4])
else
  redis.call('XADD', KEYS[1], '*', 'p', ARGV[4])
end
return 1
"""
)

# KEYS: ready, dead. ARGV: group, consumer, id, payload, error, limit
_BURY = (
    _OWNED
    + """
if not owned(ARGV[3]) then return 0 end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[3])
redis.call('XDEL', KEYS[1], ARGV[3])
redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[6], '*', 'p', ARGV[4], 'e', ARGV[5])
return 1
"""
)

# KEYS: ready, dead. ARGV: dead_id, payload
_REVIVE = """
if redis.call('XDEL', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('XADD', KEYS[1], '*', 'p', ARGV[2])
return 1
"""

# Deleting a consumer drops its pending entries, so only do it when there are none.
# KEYS: ready. ARGV: group, consumer
_FORGET = """
if #redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2]) == 0 then
  redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
end
"""


def _ms(seconds: float) -> int:
    return max(0, round(seconds * 1000))


class RedisBackend(Backend):
    """Redis Streams with a consumer group per queue. Needs Redis 6.2 or newer."""

    def __init__(self, url: str, *, prefix: str = "kyuu", **options: Any) -> None:
        self._url = url
        self._prefix = prefix
        self._options = {
            "protocol": 2,  # reply shapes differ in RESP3
            "max_connections": 100,
            "timeout": 30,  # a burst of calls waits for a free connection instead of failing
            **options,
            "decode_responses": True,
        }
        # An asyncio client belongs to the event loop it was first used in.
        self._clients: WeakKeyDictionary[asyncio.AbstractEventLoop, Any] = WeakKeyDictionary()
        self._sync: Any = None
        self._sync_lock = threading.Lock()

    @property
    def _client(self) -> Any:
        loop = asyncio.get_running_loop()
        client = self._clients.get(loop)
        if client is None:
            pool = redis.asyncio.BlockingConnectionPool.from_url(self._url, **self._options)
            client = redis.asyncio.Redis.from_pool(pool)
            self._clients[loop] = client
        return client

    def _key(self, queue: str, kind: str) -> str:
        # The braces keep all keys of one queue in one Redis Cluster slot.
        return f"{self._prefix}:{{{queue}}}:{kind}"

    async def _eval(self, script: str, keys: list[str], *args: Any) -> Any:
        return await cast(Awaitable[Any], self._client.register_script(script)(keys, args))

    async def _create_group(self, ready: str) -> None:
        try:
            await self._client.xgroup_create(ready, GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def enqueue(self, queue: str, payload: str, delay: float = 0) -> None:
        keys = [self._key(queue, "ready"), self._key(queue, "delayed")]
        await self._eval(_ENQUEUE, keys, payload, _ms(delay))

    def enqueue_sync(self, queue: str, payload: str, delay: float = 0) -> None:
        with self._sync_lock:
            if self._sync is None:
                pool = redis.BlockingConnectionPool.from_url(self._url, **self._options)
                self._sync = redis.Redis.from_pool(pool)
        keys = [self._key(queue, "ready"), self._key(queue, "delayed")]
        self._sync.register_script(_ENQUEUE)(keys, [payload, _ms(delay)])

    async def fetch(
        self, queue: str, consumer: str, *, limit: int, wait: float, lease: float
    ) -> list[Delivery]:
        try:
            return await self._fetch(queue, consumer, limit, wait, lease)
        except ResponseError as exc:
            if "NOGROUP" not in str(exc):
                raise
        # First use of the queue, or somebody flushed Redis.
        await self._create_group(self._key(queue, "ready"))
        return await self._fetch(queue, consumer, limit, wait, lease)

    async def _fetch(
        self, queue: str, consumer: str, limit: int, wait: float, lease: float
    ) -> list[Delivery]:
        ready = self._key(queue, "ready")
        reclaimed = await self._eval(
            _PREPARE, [ready, self._key(queue, "delayed")], GROUP, consumer, _ms(lease), limit
        )
        if reclaimed:
            return [Delivery(id_, queue, consumer, p, int(n)) for id_, p, n in reclaimed]
        block = max(1, _ms(wait))  # BLOCK 0 would wait forever
        reply = await self._client.xreadgroup(
            GROUP, consumer, {ready: ">"}, count=limit, block=block
        )
        return [
            Delivery(id_, queue, consumer, fields["p"], 1)
            for _, entries in reply or []
            for id_, fields in entries
        ]

    async def extend(self, deliveries: list[Delivery]) -> None:
        groups: dict[tuple[str, str], list[str]] = {}
        for d in deliveries:
            groups.setdefault((d.queue, d.consumer), []).append(d.id)
        for (queue, consumer), ids in groups.items():
            await self._eval(_EXTEND, [self._key(queue, "ready")], GROUP, consumer, *ids)

    async def ack(self, delivery: Delivery) -> None:
        ready = self._key(delivery.queue, "ready")
        async with self._client.pipeline(transaction=True) as pipe:
            pipe.xack(ready, GROUP, delivery.id)
            pipe.xdel(ready, delivery.id)
            await pipe.execute()

    async def retry(self, delivery: Delivery, payload: str, delay: float) -> bool:
        keys = [self._key(delivery.queue, "ready"), self._key(delivery.queue, "delayed")]
        return bool(
            await self._eval(
                _RETRY, keys, GROUP, delivery.consumer, delivery.id, payload, _ms(delay)
            )
        )

    async def bury(self, delivery: Delivery, payload: str, error: str) -> bool:
        keys = [self._key(delivery.queue, "ready"), self._key(delivery.queue, "dead")]
        return bool(
            await self._eval(
                _BURY, keys, GROUP, delivery.consumer, delivery.id, payload, error, DEAD_LIMIT
            )
        )

    async def stats(self, queue: str) -> Stats:
        client = self._client
        ready = self._key(queue, "ready")
        try:
            running = int((await client.xpending(ready, GROUP))["pending"])
        except ResponseError as exc:
            if "NOGROUP" not in str(exc):
                raise
            running = 0
        total = await client.xlen(ready)
        return Stats(
            ready=max(0, total - running),
            delayed=await client.zcard(self._key(queue, "delayed")),
            running=running,
            dead=await client.xlen(self._key(queue, "dead")),
        )

    async def dead_letters(self, queue: str, limit: int = 100) -> list[DeadLetter]:
        entries = await self._client.xrange(self._key(queue, "dead"), count=limit)
        return [
            DeadLetter(id_, fields["p"], fields["e"], int(id_.split("-")[0]) / 1000)
            for id_, fields in entries
        ]

    async def revive(self, queue: str, dead_id: str, payload: str) -> bool:
        keys = [self._key(queue, "ready"), self._key(queue, "dead")]
        return bool(await self._eval(_REVIVE, keys, dead_id, payload))

    async def forget_consumer(self, queue: str, consumer: str) -> None:
        await self._eval(_FORGET, [self._key(queue, "ready")], GROUP, consumer)

    async def close(self) -> None:
        client = self._clients.pop(asyncio.get_running_loop(), None)
        if client is not None:
            await client.aclose()
