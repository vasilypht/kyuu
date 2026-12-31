"""The contract between a worker and a storage.

A backend stores opaque text and knows nothing about tasks. Delivery is at least once: a payload
is leased to a consumer and goes to another one when the lease expires::

    enqueue ──> ready ──fetch──> running ──ack────> gone
                  ^                 │ ├────bury───> dead ──revive──> ready
                  │                 │ └─lease expired─> running at another consumer
              delayed <────retry────┘
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Literal


@dataclass(slots=True, frozen=True)
class Delivery:
    """A payload leased to one consumer.

    Attributes
    ----------
    id : str
        Identifies the payload in its queue while it is running.
    queue : str
        Queue it came from.
    consumer : str
        Who holds the lease.
    payload : str
        The stored text.
    deliveries : int
        How many times this payload was handed out. Above 1 means a consumer was lost.
    """

    id: str
    queue: str
    consumer: str
    payload: str
    deliveries: int


@dataclass(slots=True, frozen=True)
class DeadLetter:
    """A payload that will not run again by itself.

    Attributes
    ----------
    id : str
        Identifies the letter for :meth:`Backend.revive`.
    payload : str
        The stored text.
    error : str
        Why it ended here, usually a traceback.
    failed_at : float
        Unix time, by the clock of the storage.
    """

    id: str
    payload: str
    error: str
    failed_at: float


@dataclass(slots=True, frozen=True)
class Stats:
    """Sizes of one queue.

    Attributes
    ----------
    ready : int
        Waiting for a free worker.
    delayed : int
        Waiting for their time.
    running : int
        Leased, including leases that have expired and were not taken over yet.
    dead : int
        Dead letters.
    """

    ready: int
    delayed: int
    running: int
    dead: int


@dataclass(slots=True, frozen=True)
class Record:
    """What is known about a payload that was stored by :meth:`Backend.spawn`.

    Attributes
    ----------
    status : Literal["pending", "succeeded", "failed"]
        Pending until the payload is acknowledged or buried.
    payload : str
        The result or the error. Empty while pending.
    """

    status: Literal["pending", "succeeded", "failed"]
    payload: str


@dataclass(slots=True, frozen=True)
class Outcome:
    """What to write into a record when its payload is finished.

    Attributes
    ----------
    id : str
        Id of the record.
    payload : str
        The result or the error.
    ttl : float | None
        Seconds to keep the record from now on. None means forever.
    """

    id: str
    payload: str
    ttl: float | None


class Backend(ABC):
    """Storage of queues. Queues appear on first use."""

    @abstractmethod
    async def enqueue(self, queue: str, payload: str, delay: float = 0) -> None:
        """Store a payload.

        Parameters
        ----------
        queue : str
            Queue name.
        payload : str
            Text to store.
        delay : float
            Seconds before it may be fetched.
        """

    @abstractmethod
    def enqueue_sync(self, queue: str, payload: str, delay: float = 0) -> None:
        """Do the same as :meth:`enqueue` without an event loop, from any thread.

        Parameters
        ----------
        queue : str
            Queue name.
        payload : str
            Text to store.
        delay : float
            Seconds before it may be fetched.
        """

    @abstractmethod
    async def fetch(self, queue: str, consumer: str, *, limit: int, wait: float, lease: float) -> list[Delivery]:
        """Lease payloads to a consumer: expired leases first, then the oldest ready ones.

        Do not cancel this call: payloads that were already leased would run only after the lease
        expires.

        Parameters
        ----------
        queue : str
            Queue name.
        consumer : str
            Unique name of the caller.
        limit : int
            Most payloads to return.
        wait : float
            Seconds to wait when there is nothing to return.
        lease : float
            Seconds before an unrenewed delivery goes to another consumer.

        Returns
        -------
        list[Delivery]
            Empty when nothing appeared in time.
        """

    @abstractmethod
    async def extend(self, deliveries: list[Delivery]) -> None:
        """Renew leases for their full time. Skips the ones that moved to another consumer.

        Parameters
        ----------
        deliveries : list[Delivery]
            Deliveries to keep, from any queues.
        """

    @abstractmethod
    async def spawn(self, queue: str, payload: str, record_id: str, delay: float = 0) -> bool:
        """Atomically store a payload and a pending record, unless the work is done or under way.

        Parameters
        ----------
        queue : str
            Queue name. Records belong to a queue as well.
        payload : str
            Text to store.
        record_id : str
            Id of the record.
        delay : float
            Seconds before the payload may be fetched.

        Returns
        -------
        bool
            False, with nothing changed, if there is a pending or succeeded record.
        """

    @abstractmethod
    async def records(self, queue: str, ids: list[str]) -> list[Record | None]:
        """Read records.

        Parameters
        ----------
        queue : str
            Queue name.
        ids : list[str]
            Ids of the records.

        Returns
        -------
        list[Record | None]
            In the order of `ids`. None for a record that has expired or never existed.
        """

    @abstractmethod
    async def ack(self, delivery: Delivery, outcome: Outcome | None = None) -> None:
        """Forget a finished payload, even if the lease was lost: the work is done.

        Parameters
        ----------
        delivery : Delivery
            What has finished.
        outcome : Outcome | None
            Record to mark as succeeded in the same step.
        """

    @abstractmethod
    async def retry(self, delivery: Delivery, payload: str, delay: float) -> bool:
        """Atomically replace a delivery with a new payload in the same queue.

        Parameters
        ----------
        delivery : Delivery
            What to replace.
        payload : str
            The new text.
        delay : float
            Seconds before it may be fetched.

        Returns
        -------
        bool
            False, with nothing changed, if the lease belongs to another consumer by now.
        """

    @abstractmethod
    async def bury(self, delivery: Delivery, payload: str, error: str, outcome: Outcome | None = None) -> bool:
        """Atomically move a delivery to the dead letters.

        Parameters
        ----------
        delivery : Delivery
            What to move.
        payload : str
            Text to keep.
        error : str
            Why it failed.
        outcome : Outcome | None
            Record to mark as failed in the same step.

        Returns
        -------
        bool
            False, with nothing changed, if the lease belongs to another consumer by now.
        """

    @abstractmethod
    async def stats(self, queue: str) -> Stats:
        """Count the payloads of a queue.

        Parameters
        ----------
        queue : str
            Queue name.

        Returns
        -------
        Stats
            Zeros for a queue that was never used.
        """

    @abstractmethod
    async def dead_letters(self, queue: str, limit: int = 100) -> list[DeadLetter]:
        """List dead letters.

        Parameters
        ----------
        queue : str
            Queue name.
        limit : int
            Most letters to return.

        Returns
        -------
        list[DeadLetter]
            Oldest first.
        """

    @abstractmethod
    async def revive(self, queue: str, dead_id: str, payload: str, record_id: str | None = None) -> bool:
        """Atomically move a dead letter back to the queue.

        Parameters
        ----------
        queue : str
            Queue name.
        dead_id : str
            Id of the letter.
        payload : str
            Text to enqueue instead of the stored one.
        record_id : str | None
            Record to mark as pending in the same step.

        Returns
        -------
        bool
            False if there is no such letter, for example when it was revived already.
        """

    async def forget_consumer(self, queue: str, consumer: str) -> None:  # noqa: B027 - optional hook
        """Drop bookkeeping about a consumer that shuts down. Must not lose its deliveries.

        Parameters
        ----------
        queue : str
            Queue name.
        consumer : str
            Name that was passed to :meth:`fetch`.
        """

    async def close(self) -> None:  # noqa: B027 - optional hook
        """Close the connections of the current event loop. The backend stays usable."""
