"""How a worker lets tasks wait for their subtasks without blocking a queue.

A waiting parent gives its concurrency slot away. Otherwise parents that fill a queue would wait
forever for children in the same queue.
"""

import asyncio

from .backends import Backend, Record
from .log import get_logger

logger = get_logger("kyuu.worker")

# Seconds between looking for results of children that run in other workers. Children of this
# worker announce themselves.
_POLL_SECONDS = 0.2

_ERROR_PAUSE = 1.0

# Records per request, so that thousands of waiting tasks do not make one huge reply.
_BATCH = 500


class Slots:
    """Concurrency of one queue in one worker.

    Parameters
    ----------
    limit : int
        How many tasks may run at once.

    Attributes
    ----------
    limit : int
        The same as the parameter.
    occupied : int
        Tasks that run or are about to. Exceeds the limit for a moment when a parent resumes just
        after new tasks were fetched; the semaphore makes the late ones wait.
    freed : asyncio.Event
        Set whenever `occupied` goes down.
    semaphore : asyncio.Semaphore
        Enforces the limit.
    """

    def __init__(self, limit: int) -> None:
        super().__init__()
        self.limit: int = limit
        self.occupied: int = 0
        self.freed: asyncio.Event = asyncio.Event()
        self.semaphore: asyncio.Semaphore = asyncio.Semaphore(limit)

    @property
    def free(self) -> int:
        """How many tasks may be fetched. Never negative."""
        return max(0, self.limit - self.occupied)


class Slot:
    """Place of one task among the slots of its queue. Counted from its creation.

    Parameters
    ----------
    slots : Slots
        Slots of the queue.

    Attributes
    ----------
    timeout : asyncio.Timeout | None
        Time limit of the attempt, which stands still while the task waits. None when there is no
        attempt running.
    """

    def __init__(self, slots: Slots) -> None:
        super().__init__()
        self.timeout: asyncio.Timeout | None = None
        self._slots: Slots = slots
        self._counted: bool = True
        self._held: bool = False
        self._remaining: float | None = None
        self._lock: asyncio.Lock = asyncio.Lock()  # branches of one task may resume together
        slots.occupied += 1

    @property
    def suspended(self) -> bool:
        """Whether the task only waits for its children."""
        return not self._counted

    async def acquire(self) -> None:
        """Wait for the turn to run."""
        async with self._lock:
            if self._held:
                return
            if not self._counted:
                self._counted = True
                self._slots.occupied += 1
            _ = await self._slots.semaphore.acquire()
            self._held = True

    def suspend(self) -> None:
        """Give the place away and stop the timeout."""
        if not self._held:
            return
        self.release()
        limit = self.timeout
        if limit is not None and not limit.expired() and (when := limit.when()) is not None:
            self._remaining = when - asyncio.get_running_loop().time()
            limit.reschedule(None)

    async def resume(self) -> None:
        """Wait for a place again, then restart the timeout with the time that was left."""
        await self.acquire()
        limit, remaining = self.timeout, self._remaining
        self._remaining = None
        if limit is not None and remaining is not None and not limit.expired():
            limit.reschedule(asyncio.get_running_loop().time() + max(0.0, remaining))

    def release(self) -> None:
        """Give the place away. Safe to call twice."""
        if self._held:
            self._held = False
            self._slots.semaphore.release()
        if self._counted:
            self._counted = False
            self._slots.occupied -= 1
        self._slots.freed.set()


class ResultWatcher:
    """Asks the backend about all awaited subtasks of a worker at once.

    One request for everybody keeps the number of connections independent of the number of
    waiting tasks.

    Parameters
    ----------
    backend : Backend
        Where the records are.
    """

    def __init__(self, backend: Backend) -> None:
        super().__init__()
        self._backend: Backend = backend
        self._waiting: dict[tuple[str, str], list[asyncio.Future[Record | None]]] = {}
        self._wake: asyncio.Event = asyncio.Event()

    async def wait(self, queue: str, id_: str) -> Record | None:
        """Wait until a subtask finishes.

        Parameters
        ----------
        queue : str
            Queue of the subtask.
        id_ : str
            Its id.

        Returns
        -------
        Record | None
            Its finished record, or None if there is no record any more.
        """
        future: asyncio.Future[Record | None] = asyncio.get_running_loop().create_future()
        futures = self._waiting.setdefault((queue, id_), [])
        futures.append(future)
        self._wake.set()
        try:
            return await future
        finally:
            futures.remove(future)
            if not futures and self._waiting.get((queue, id_)) is futures:
                del self._waiting[queue, id_]

    def check_now(self) -> None:
        """Look for results without waiting for the next poll."""
        self._wake.set()

    async def run(self) -> None:
        """Deliver results until cancelled."""
        while True:
            _ = await self._wake.wait()
            self._wake.clear()  # before reading, so that news during the reading is not lost
            pause = _POLL_SECONDS
            try:
                await self._check()
            except Exception as exc:
                logger.warning("could not read results of subtasks", retry_in=_ERROR_PAUSE, error=repr(exc))
                pause = _ERROR_PAUSE
            if self._waiting:
                _ = asyncio.get_running_loop().call_later(pause, self._wake.set)

    async def _check(self) -> None:
        """Read the records of all awaited subtasks and wake up those who wait for finished ones."""
        by_queue: dict[str, list[str]] = {}
        for queue, id_ in self._waiting:
            by_queue.setdefault(queue, []).append(id_)
        for queue, ids in by_queue.items():
            for start in range(0, len(ids), _BATCH):
                batch = ids[start : start + _BATCH]
                for id_, record in zip(batch, await self._backend.records(queue, batch), strict=True):
                    if record is not None and record.status == "pending":
                        continue
                    for future in self._waiting.get((queue, id_), []):
                        if not future.done():
                            future.set_result(record)
