"""Queues in the memory of one process, for tests and local experiments."""

import asyncio
import heapq
import itertools
import threading
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal, override

from .base import Backend, DeadLetter, Delivery, Outcome, Record, Stats

# Seconds between checks in `fetch`. Polling, unlike an event, also notices payloads that other
# threads enqueue.
_POLL_SECONDS = 0.005


@dataclass(slots=True)
class _Lease:
    """A running payload.

    Attributes
    ----------
    payload : str
        The stored text.
    consumer : str
        Current holder.
    lease : float
        Length of the lease in seconds, used to renew it.
    deadline : float
        Clock time when it expires.
    deliveries : int
        How many times the payload was handed out.
    """

    payload: str
    consumer: str
    lease: float
    deadline: float
    deliveries: int


@dataclass(slots=True)
class _Queue:
    """State of one queue.

    Attributes
    ----------
    ready : deque[tuple[str, str]]
        Pairs of id and payload, oldest first.
    delayed : list[tuple[float, int, str]]
        Heap of due time, number and payload. The number keeps the order of equal times.
    running : dict[str, _Lease]
        Leases by id.
    dead : dict[str, DeadLetter]
        Dead letters by id, oldest first.
    records : dict[str, tuple[Record, float | None]]
        Records by id, with the clock time when they expire.
    """

    ready: deque[tuple[str, str]] = field(default_factory=deque)
    delayed: list[tuple[float, int, str]] = field(default_factory=list)
    running: dict[str, _Lease] = field(default_factory=dict)
    dead: dict[str, DeadLetter] = field(default_factory=dict)
    records: dict[str, tuple[Record, float | None]] = field(default_factory=dict)


class MemoryBackend(Backend):
    """Lives in one process and is lost with it.

    Parameters
    ----------
    clock : Callable[[], float]
        Monotonic time in seconds for delays and leases. Tests pass a clock they can move.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        super().__init__()
        self._clock: Callable[[], float] = clock
        self._queues: dict[str, _Queue] = {}
        self._ids: itertools.count[int] = itertools.count(1)
        self._lock: threading.Lock = threading.Lock()  # enqueue_sync may come from any thread

    def _queue(self, name: str) -> _Queue:
        """Return the state of a queue, creating it on first use.

        Parameters
        ----------
        name : str
            Queue name.

        Returns
        -------
        _Queue
            Mutable state. Use it only while holding the lock.
        """
        return self._queues.setdefault(name, _Queue())

    def _put(self, state: _Queue, payload: str, delay: float) -> None:
        """Add a payload. The caller holds the lock.

        Parameters
        ----------
        state : _Queue
            Queue to add to.
        payload : str
            Text to store.
        delay : float
            Seconds before it becomes ready.
        """
        number = next(self._ids)
        if delay > 0:
            heapq.heappush(state.delayed, (self._clock() + delay, number, payload))
        else:
            state.ready.append((str(number), payload))

    def _owned(self, delivery: Delivery) -> _Lease | None:
        """Find the lease of a delivery. The caller holds the lock.

        Parameters
        ----------
        delivery : Delivery
            Delivery to look up.

        Returns
        -------
        _Lease | None
            None if it is finished or belongs to another consumer by now.
        """
        held = self._queue(delivery.queue).running.get(delivery.id)
        return held if held and held.consumer == delivery.consumer else None

    def _record(self, state: _Queue, id_: str) -> Record | None:
        """Read a record, dropping it if it has expired. The caller holds the lock.

        Parameters
        ----------
        state : _Queue
            Queue of the record.
        id_ : str
            Id of the record.

        Returns
        -------
        Record | None
            None if there is none.
        """
        record, expires = state.records.get(id_, (None, None))
        if expires is not None and expires <= self._clock():
            del state.records[id_]
            return None
        return record

    def _finish(self, state: _Queue, status: Literal["succeeded", "failed"], outcome: Outcome) -> None:
        """Write an outcome. The caller holds the lock.

        Parameters
        ----------
        state : _Queue
            Queue of the record.
        status : Literal["succeeded", "failed"]
            New status.
        outcome : Outcome
            What to write.
        """
        expires = None if outcome.ttl is None else self._clock() + outcome.ttl
        state.records[outcome.id] = (Record(status, outcome.payload), expires)

    def _take(self, name: str, consumer: str, limit: int, lease: float) -> list[Delivery]:
        """Lease whatever is available right now.

        Parameters
        ----------
        name : str
            Queue name.
        consumer : str
            New holder.
        limit : int
            Most payloads to return.
        lease : float
            Length of the lease in seconds.

        Returns
        -------
        list[Delivery]
            Expired leases first, then ready payloads.
        """
        now = self._clock()
        found: list[Delivery] = []
        with self._lock:
            state = self._queue(name)
            while state.delayed and state.delayed[0][0] <= now:
                _, number, payload = heapq.heappop(state.delayed)
                state.ready.append((str(number), payload))
            for id_, held in state.running.items():
                if len(found) == limit:
                    break
                if held.deadline <= now:
                    held.consumer, held.lease, held.deadline = consumer, lease, now + lease
                    held.deliveries += 1
                    found.append(Delivery(id_, name, consumer, held.payload, held.deliveries))
            while state.ready and len(found) < limit:
                id_, payload = state.ready.popleft()
                state.running[id_] = _Lease(payload, consumer, lease, now + lease, 1)
                found.append(Delivery(id_, name, consumer, payload, 1))
        return found

    @override
    async def enqueue(self, queue: str, payload: str, delay: float = 0) -> None:
        self.enqueue_sync(queue, payload, delay)

    @override
    def enqueue_sync(self, queue: str, payload: str, delay: float = 0) -> None:
        with self._lock:
            self._put(self._queue(queue), payload, delay)

    @override
    async def fetch(self, queue: str, consumer: str, *, limit: int, wait: float, lease: float) -> list[Delivery]:
        # Waiting uses the time of the event loop: a clock moved by a test may stand still.
        loop = asyncio.get_running_loop()
        give_up = loop.time() + wait
        while True:
            found = self._take(queue, consumer, limit, lease)
            if found or loop.time() >= give_up:
                return found
            await asyncio.sleep(_POLL_SECONDS)

    @override
    async def extend(self, deliveries: list[Delivery]) -> None:
        with self._lock:
            for delivery in deliveries:
                if held := self._owned(delivery):
                    held.deadline = self._clock() + held.lease

    @override
    async def spawn(self, queue: str, payload: str, record_id: str, delay: float = 0) -> bool:
        with self._lock:
            state = self._queue(queue)
            record = self._record(state, record_id)
            if record is not None and record.status != "failed":
                return False
            state.records[record_id] = (Record("pending", ""), None)
            self._put(state, payload, delay)
            return True

    @override
    async def records(self, queue: str, ids: list[str]) -> list[Record | None]:
        with self._lock:
            state = self._queue(queue)
            return [self._record(state, id_) for id_ in ids]

    @override
    async def ack(self, delivery: Delivery, outcome: Outcome | None = None) -> None:
        with self._lock:
            state = self._queue(delivery.queue)
            _ = state.running.pop(delivery.id, None)
            if outcome is not None:
                self._finish(state, "succeeded", outcome)

    @override
    async def retry(self, delivery: Delivery, payload: str, delay: float) -> bool:
        with self._lock:
            if not self._owned(delivery):
                return False
            state = self._queue(delivery.queue)
            del state.running[delivery.id]
            self._put(state, payload, delay)
            return True

    @override
    async def bury(self, delivery: Delivery, payload: str, error: str, outcome: Outcome | None = None) -> bool:
        with self._lock:
            if not self._owned(delivery):
                return False
            state = self._queue(delivery.queue)
            del state.running[delivery.id]
            state.dead[delivery.id] = DeadLetter(delivery.id, payload, error, time.time())
            if outcome is not None:
                self._finish(state, "failed", outcome)
            return True

    @override
    async def stats(self, queue: str) -> Stats:
        with self._lock:
            state = self._queue(queue)
            return Stats(len(state.ready), len(state.delayed), len(state.running), len(state.dead))

    @override
    async def dead_letters(self, queue: str, limit: int = 100) -> list[DeadLetter]:
        with self._lock:
            return list(itertools.islice(self._queue(queue).dead.values(), limit))

    @override
    async def revive(self, queue: str, dead_id: str, payload: str, record_id: str | None = None) -> bool:
        with self._lock:
            state = self._queue(queue)
            if state.dead.pop(dead_id, None) is None:
                return False
            if record_id is not None:
                state.records[record_id] = (Record("pending", ""), None)
            self._put(state, payload, 0)
            return True
