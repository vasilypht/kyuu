from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class Delivery:
    """A payload leased to one consumer."""

    id: str
    queue: str
    consumer: str
    payload: str
    deliveries: int
    """How many times this payload was handed out; above 1 means a worker was lost."""


@dataclass(slots=True, frozen=True)
class DeadLetter:
    id: str
    payload: str
    error: str
    failed_at: float


@dataclass(slots=True, frozen=True)
class Stats:
    ready: int
    delayed: int
    running: int
    dead: int


class Backend(ABC):
    """Stores opaque payloads. Delivery is at-least-once.

    A delivery is leased: unless it is extended or settled within `lease` seconds, it is handed
    to another consumer. `retry` and `bury` return False and change nothing if the lease has
    already moved to another consumer.
    """

    @abstractmethod
    async def enqueue(self, queue: str, payload: str, delay: float = 0) -> None: ...

    @abstractmethod
    def enqueue_sync(self, queue: str, payload: str, delay: float = 0) -> None: ...

    @abstractmethod
    async def fetch(
        self, queue: str, consumer: str, *, limit: int, wait: float, lease: float
    ) -> list[Delivery]:
        """Return up to `limit` deliveries, waiting at most `wait` seconds for the first one."""

    @abstractmethod
    async def extend(self, deliveries: list[Delivery]) -> None:
        """Renew the leases that are still owned by their consumers."""

    @abstractmethod
    async def ack(self, delivery: Delivery) -> None: ...

    @abstractmethod
    async def retry(self, delivery: Delivery, payload: str, delay: float) -> bool:
        """Atomically replace the delivery with a new payload."""

    @abstractmethod
    async def bury(self, delivery: Delivery, payload: str, error: str) -> bool:
        """Atomically move the delivery to the dead letter queue."""

    @abstractmethod
    async def stats(self, queue: str) -> Stats: ...

    @abstractmethod
    async def dead_letters(self, queue: str, limit: int = 100) -> list[DeadLetter]: ...

    @abstractmethod
    async def revive(self, queue: str, dead_id: str, payload: str) -> bool:
        """Move one dead letter back to the queue as `payload`."""

    async def forget_consumer(self, queue: str, consumer: str) -> None:  # noqa: B027
        """Called on graceful shutdown."""

    async def close(self) -> None:  # noqa: B027
        """Release the connections of the current event loop."""
