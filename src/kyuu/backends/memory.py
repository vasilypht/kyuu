from __future__ import annotations

import asyncio
import heapq
import itertools
import threading
import time
from collections import deque
from dataclasses import dataclass, field

from .base import Backend, DeadLetter, Delivery, Stats

POLL = 0.005


@dataclass(slots=True)
class _Lease:
    payload: str
    consumer: str
    lease: float
    deadline: float
    deliveries: int


@dataclass(slots=True)
class _Queue:
    ready: deque[tuple[str, str]] = field(default_factory=deque)
    delayed: list[tuple[float, int, str]] = field(default_factory=list)
    running: dict[str, _Lease] = field(default_factory=dict)
    dead: dict[str, DeadLetter] = field(default_factory=dict)


class MemoryBackend(Backend):
    """Lives in one process and is lost with it. For tests and local experiments."""

    def __init__(self) -> None:
        self._queues: dict[str, _Queue] = {}
        self._ids = itertools.count(1)
        self._lock = threading.Lock()  # enqueue_sync may be called from any thread

    def _queue(self, name: str) -> _Queue:
        return self._queues.setdefault(name, _Queue())

    def _put(self, q: _Queue, payload: str, delay: float) -> None:
        number = next(self._ids)
        if delay > 0:
            heapq.heappush(q.delayed, (time.monotonic() + delay, number, payload))
        else:
            q.ready.append((str(number), payload))

    async def enqueue(self, queue: str, payload: str, delay: float = 0) -> None:
        self.enqueue_sync(queue, payload, delay)

    def enqueue_sync(self, queue: str, payload: str, delay: float = 0) -> None:
        with self._lock:
            self._put(self._queue(queue), payload, delay)

    async def fetch(
        self, queue: str, consumer: str, *, limit: int, wait: float, lease: float
    ) -> list[Delivery]:
        give_up = time.monotonic() + wait
        while True:
            found = self._take(queue, consumer, limit, lease)
            if found or time.monotonic() >= give_up:
                return found
            await asyncio.sleep(POLL)

    def _take(self, name: str, consumer: str, limit: int, lease: float) -> list[Delivery]:
        now = time.monotonic()
        found: list[Delivery] = []
        with self._lock:
            q = self._queue(name)
            while q.delayed and q.delayed[0][0] <= now:
                _, number, payload = heapq.heappop(q.delayed)
                q.ready.append((str(number), payload))
            for id_, held in q.running.items():
                if len(found) == limit:
                    break
                if held.deadline <= now:
                    held.consumer, held.lease, held.deadline = consumer, lease, now + lease
                    held.deliveries += 1
                    found.append(Delivery(id_, name, consumer, held.payload, held.deliveries))
            while q.ready and len(found) < limit:
                id_, payload = q.ready.popleft()
                q.running[id_] = _Lease(payload, consumer, lease, now + lease, 1)
                found.append(Delivery(id_, name, consumer, payload, 1))
        return found

    def _owned(self, delivery: Delivery) -> _Lease | None:
        held = self._queue(delivery.queue).running.get(delivery.id)
        return held if held and held.consumer == delivery.consumer else None

    async def extend(self, deliveries: list[Delivery]) -> None:
        with self._lock:
            for delivery in deliveries:
                if held := self._owned(delivery):
                    held.deadline = time.monotonic() + held.lease

    async def ack(self, delivery: Delivery) -> None:
        with self._lock:
            self._queue(delivery.queue).running.pop(delivery.id, None)

    async def retry(self, delivery: Delivery, payload: str, delay: float) -> bool:
        with self._lock:
            if not self._owned(delivery):
                return False
            q = self._queue(delivery.queue)
            del q.running[delivery.id]
            self._put(q, payload, delay)
            return True

    async def bury(self, delivery: Delivery, payload: str, error: str) -> bool:
        with self._lock:
            if not self._owned(delivery):
                return False
            q = self._queue(delivery.queue)
            del q.running[delivery.id]
            q.dead[delivery.id] = DeadLetter(delivery.id, payload, error, time.time())
            return True

    async def stats(self, queue: str) -> Stats:
        with self._lock:
            q = self._queue(queue)
            return Stats(len(q.ready), len(q.delayed), len(q.running), len(q.dead))

    async def dead_letters(self, queue: str, limit: int = 100) -> list[DeadLetter]:
        with self._lock:
            return list(itertools.islice(self._queue(queue).dead.values(), limit))

    async def revive(self, queue: str, dead_id: str, payload: str) -> bool:
        with self._lock:
            q = self._queue(queue)
            if q.dead.pop(dead_id, None) is None:
                return False
            self._put(q, payload, 0)
            return True
