"""Queues in Redis Streams.

Every queue has the keys ``{prefix}:{{queue}}:ready``, ``:delayed`` and ``:dead``, and a key
``:record:{id}`` for every spawned payload. A consumer
group on ``ready`` tracks leases: a pending entry is a running payload, and its idle time is the
age of the lease. State changes that touch several keys are Lua scripts, so a crash in between
cannot lose or duplicate a payload.
"""

import asyncio
import threading
from typing import Literal, cast, override
from weakref import WeakKeyDictionary

from ..errors import ConfigError
from .base import Backend, DeadLetter, Delivery, Outcome, Record, Stats

try:
    import redis
    import redis.asyncio
    from redis.exceptions import ResponseError
except ImportError as exc:
    raise ConfigError("the Redis backend needs an extra package: pip install 'kyuu[redis]'") from exc

_GROUP = "kyuu"

# Dead letters above this number push out the oldest ones, so that a broken task cannot fill the
# memory of Redis.
_DEAD_LIMIT = 10_000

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

# The first character of a record is its status, so that a script can read it alone.
_STATUSES: dict[str, Literal["pending", "succeeded", "failed"]] = {"p": "pending", "s": "succeeded", "f": "failed"}

# KEYS: ready, delayed, record. ARGV: payload, delay_ms
_SPAWN = (
    """
local status = redis.call('GETRANGE', KEYS[3], 0, 0)
if status == 'p' or status == 's' then return 0 end
redis.call('SET', KEYS[3], 'p')
"""
    + _ENQUEUE
    + """
return 1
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

# KEYS: ready, dead, and optionally record.
# ARGV: group, consumer, id, payload, error, limit, and optionally outcome, ttl_ms or 0 for no limit
_BURY = (
    _OWNED
    + """
if not owned(ARGV[3]) then return 0 end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[3])
redis.call('XDEL', KEYS[1], ARGV[3])
redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[6], '*', 'p', ARGV[4], 'e', ARGV[5])
if KEYS[3] then
  redis.call('SET', KEYS[3], 'f' .. ARGV[7])
  if tonumber(ARGV[8]) > 0 then redis.call('PEXPIRE', KEYS[3], ARGV[8]) end
end
return 1
"""
)

# KEYS: ready, dead, and optionally record. ARGV: dead_id, payload
_REVIVE = """
if redis.call('XDEL', KEYS[2], ARGV[1]) == 0 then return 0 end
if KEYS[3] then redis.call('SET', KEYS[3], 'p') end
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
    """Convert seconds to whole milliseconds.

    Parameters
    ----------
    seconds : float
        Duration. Negative values count as zero.

    Returns
    -------
    int
        Milliseconds.
    """
    return max(0, round(seconds * 1000))


def _ttl_ms(outcome: Outcome) -> int:
    """Convert the lifetime of a record for Redis.

    Parameters
    ----------
    outcome : Outcome
        What will be written.

    Returns
    -------
    int
        Milliseconds, at least 1, or 0 for no limit.
    """
    return 0 if outcome.ttl is None else max(1, _ms(outcome.ttl))


class RedisBackend(Backend):
    """Needs Redis 6.2 or newer. Connects on first use.

    Tasks are as durable as Redis itself: without AOF a crash of Redis loses recent ones.

    Parameters
    ----------
    url : str
        Address as redis-py understands it. Options of the connection go to its query.
    prefix : str
        Start of every key. Apps with different prefixes can share one database.
    max_connections : int
        Size of the pool. Every served queue holds one connection while it waits for work.
    pool_timeout : float
        Seconds a call waits for a free connection. A burst of calls queues up instead of failing.
    """

    def __init__(self, url: str, *, prefix: str = "kyuu", max_connections: int = 100, pool_timeout: float = 30) -> None:
        super().__init__()
        self._url: str = url
        self._prefix: str = prefix
        self._max_connections: int = max_connections
        self._pool_timeout: float = pool_timeout
        # An asyncio client belongs to the event loop it was first used in.
        self._clients: WeakKeyDictionary[asyncio.AbstractEventLoop, redis.asyncio.Redis] = WeakKeyDictionary()
        self._sync_client: redis.Redis | None = None
        self._sync_lock: threading.Lock = threading.Lock()

    @property
    def _client(self) -> redis.asyncio.Redis:
        """Client of the running event loop, created on first use."""
        loop = asyncio.get_running_loop()
        client = self._clients.get(loop)
        if client is None:
            pool = redis.asyncio.BlockingConnectionPool.from_url(
                self._url,
                protocol=2,  # reply shapes differ in RESP3
                decode_responses=True,
                max_connections=self._max_connections,
                timeout=self._pool_timeout,
            )
            client = redis.asyncio.Redis.from_pool(pool)
            self._clients[loop] = client
        return client

    def _get_sync_client(self) -> redis.Redis:
        """Return the client for code without an event loop.

        Returns
        -------
        redis.Redis
            One client for all threads, created on first use.
        """
        with self._sync_lock:
            if self._sync_client is None:
                pool = redis.BlockingConnectionPool.from_url(
                    self._url,
                    protocol=2,
                    decode_responses=True,
                    max_connections=self._max_connections,
                    timeout=self._pool_timeout,
                )
                self._sync_client = redis.Redis.from_pool(pool)
            return self._sync_client

    def _key(self, queue: str, kind: str) -> str:
        """Build a key name.

        Parameters
        ----------
        queue : str
            Queue name. The braces keep all keys of a queue in one Redis Cluster slot, which
            scripts require.
        kind : str
            ``"ready"``, ``"delayed"``, ``"dead"`` or ``"record:{id}"``.

        Returns
        -------
        str
            For example ``kyuu:{emails}:ready``.
        """
        return f"{self._prefix}:{{{queue}}}:{kind}"

    async def _eval(self, script: str, keys: list[str], *args: str | int) -> object:
        """Run a Lua script, uploading it when Redis does not have it.

        Parameters
        ----------
        script : str
            Source of the script.
        keys : list[str]
            Its ``KEYS``.
        *args : str | int
            Its ``ARGV``.

        Returns
        -------
        object
            The reply. Its shape depends on the script.
        """
        return cast("object", await self._client.register_script(script)(keys, args))

    async def _fetch(self, queue: str, consumer: str, limit: int, wait: float, lease: float) -> list[Delivery]:
        """Do the work of :meth:`fetch` for a queue whose consumer group exists.

        Parameters
        ----------
        queue : str
            Queue name.
        consumer : str
            Name of the caller.
        limit : int
            Most payloads to return.
        wait : float
            Seconds to wait for new ones.
        lease : float
            Idle seconds after which a pending entry is taken over.

        Returns
        -------
        list[Delivery]
            Either taken over payloads or new ones.
        """
        ready = self._key(queue, "ready")
        reply = await self._eval(_PREPARE, [ready, self._key(queue, "delayed")], _GROUP, consumer, _ms(lease), limit)
        # The casts below describe replies whose shape is fixed by _PREPARE and by XREADGROUP.
        if reclaimed := cast("list[tuple[str, str, int]]", reply):
            return [Delivery(id_, queue, consumer, payload, int(count)) for id_, payload, count in reclaimed]
        block = max(1, _ms(wait))  # BLOCK 0 would wait forever
        streams = cast(
            "list[tuple[str, list[tuple[str, dict[str, str]]]]] | None",
            await self._client.xreadgroup(_GROUP, consumer, {ready: ">"}, count=limit, block=block),
        )
        return [
            Delivery(id_, queue, consumer, fields["p"], 1) for _, entries in streams or [] for id_, fields in entries
        ]

    @override
    async def enqueue(self, queue: str, payload: str, delay: float = 0) -> None:
        keys = [self._key(queue, "ready"), self._key(queue, "delayed")]
        _ = await self._eval(_ENQUEUE, keys, payload, _ms(delay))

    @override
    def enqueue_sync(self, queue: str, payload: str, delay: float = 0) -> None:
        keys = [self._key(queue, "ready"), self._key(queue, "delayed")]
        _ = self._get_sync_client().register_script(_ENQUEUE)(keys, [payload, _ms(delay)])

    @override
    async def fetch(self, queue: str, consumer: str, *, limit: int, wait: float, lease: float) -> list[Delivery]:
        try:
            return await self._fetch(queue, consumer, limit, wait, lease)
        except ResponseError as exc:
            if "NOGROUP" not in str(exc):
                raise
        # First use of the queue, or somebody flushed Redis.
        try:
            _ = await self._client.xgroup_create(self._key(queue, "ready"), _GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):  # another worker was faster
                raise
        return await self._fetch(queue, consumer, limit, wait, lease)

    @override
    async def extend(self, deliveries: list[Delivery]) -> None:
        groups: dict[tuple[str, str], list[str]] = {}
        for delivery in deliveries:
            groups.setdefault((delivery.queue, delivery.consumer), []).append(delivery.id)
        for (queue, consumer), ids in groups.items():
            _ = await self._eval(_EXTEND, [self._key(queue, "ready")], _GROUP, consumer, *ids)

    @override
    async def spawn(self, queue: str, payload: str, record_id: str, delay: float = 0) -> bool:
        keys = [self._key(queue, "ready"), self._key(queue, "delayed"), self._key(queue, f"record:{record_id}")]
        return bool(await self._eval(_SPAWN, keys, payload, _ms(delay)))

    @override
    async def records(self, queue: str, ids: list[str]) -> list[Record | None]:
        if not ids:
            return []
        keys = [self._key(queue, f"record:{id_}") for id_ in ids]
        found = cast("list[str | None]", await self._client.mget(keys))
        return [Record(_STATUSES[text[0]], text[1:]) if text else None for text in found]

    @override
    async def ack(self, delivery: Delivery, outcome: Outcome | None = None) -> None:
        ready = self._key(delivery.queue, "ready")
        async with self._client.pipeline(transaction=True) as pipe:
            _ = pipe.xack(ready, _GROUP, delivery.id)
            _ = pipe.xdel(ready, delivery.id)
            if outcome is not None:
                record = self._key(delivery.queue, f"record:{outcome.id}")
                _ = pipe.set(record, "s" + outcome.payload, px=_ttl_ms(outcome) or None)
            _ = await pipe.execute()

    @override
    async def retry(self, delivery: Delivery, payload: str, delay: float) -> bool:
        keys = [self._key(delivery.queue, "ready"), self._key(delivery.queue, "delayed")]
        return bool(await self._eval(_RETRY, keys, _GROUP, delivery.consumer, delivery.id, payload, _ms(delay)))

    @override
    async def bury(self, delivery: Delivery, payload: str, error: str, outcome: Outcome | None = None) -> bool:
        keys = [self._key(delivery.queue, "ready"), self._key(delivery.queue, "dead")]
        args: list[str | int] = [_GROUP, delivery.consumer, delivery.id, payload, error, _DEAD_LIMIT]
        if outcome is not None:
            keys.append(self._key(delivery.queue, f"record:{outcome.id}"))
            args += [outcome.payload, _ttl_ms(outcome)]
        return bool(await self._eval(_BURY, keys, *args))

    @override
    async def stats(self, queue: str) -> Stats:
        client = self._client
        ready = self._key(queue, "ready")
        try:
            pending = cast("dict[str, int]", await client.xpending(ready, _GROUP))
            running = pending["pending"]
        except ResponseError as exc:
            if "NOGROUP" not in str(exc):
                raise
            running = 0
        total = await client.xlen(ready)
        return Stats(
            # The two numbers are read one after another and may disagree for a moment.
            ready=max(0, total - running),
            delayed=await client.zcard(self._key(queue, "delayed")),
            running=running,
            dead=await client.xlen(self._key(queue, "dead")),
        )

    @override
    async def dead_letters(self, queue: str, limit: int = 100) -> list[DeadLetter]:
        entries = cast(
            "list[tuple[str, dict[str, str]]]", await self._client.xrange(self._key(queue, "dead"), count=limit)
        )
        # The id of a stream entry starts with the time of its creation in milliseconds.
        return [DeadLetter(id_, item["p"], item["e"], int(id_.split("-")[0]) / 1000) for id_, item in entries]

    @override
    async def revive(self, queue: str, dead_id: str, payload: str, record_id: str | None = None) -> bool:
        keys = [self._key(queue, "ready"), self._key(queue, "dead")]
        if record_id is not None:
            keys.append(self._key(queue, f"record:{record_id}"))
        return bool(await self._eval(_REVIVE, keys, dead_id, payload))

    @override
    async def forget_consumer(self, queue: str, consumer: str) -> None:
        _ = await self._eval(_FORGET, [self._key(queue, "ready")], _GROUP, consumer)

    @override
    async def close(self) -> None:
        client = self._clients.pop(asyncio.get_running_loop(), None)
        if client is not None:
            await client.aclose()
