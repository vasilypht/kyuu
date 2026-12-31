"""The App: the root of all routers, connected to a backend."""

import asyncio
import dataclasses
from collections.abc import Collection, Generator, Sequence
from contextlib import contextmanager
from typing import override

from .backends import Backend, MemoryBackend, from_url
from .errors import ConfigError
from .message import Message
from .middleware import Middleware
from .retry import Retry
from .routing import UNSET, AnyTask, Lifespan, Queue, Router, Unset


class App(Router):
    """The root router plus a backend. Connections are opened on first use.

    Parameters
    ----------
    backend : str | Backend
        Address, such as ``redis://localhost`` or ``memory://``, or a configured backend.
    lifespan : Lifespan | None
        Creates what tasks find in ``ctx.app_state``. Entered by workers only.
    middlewares : Sequence[Middleware]
        Outermost middleware.
    retry : Retry | Unset
        Default retry policy of all tasks.
    timeout : float | None | Unset
        Default time limit of all tasks.
    result_ttl : float | None | Unset
        Default lifetime of the results of subtasks.

    Attributes
    ----------
    backend : Backend
        Storage of the queues.
    """

    is_root: bool = True

    def __init__(
        self,
        backend: str | Backend,
        *,
        lifespan: Lifespan | None = None,
        middlewares: Sequence[Middleware] = (),
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
    ) -> None:
        super().__init__(
            lifespan=lifespan, middlewares=middlewares, retry=retry, timeout=timeout, result_ttl=result_ttl
        )
        self.backend: Backend = from_url(backend) if isinstance(backend, str) else backend

    @override
    def __repr__(self) -> str:
        """Show the type of the backend, not its address: that may hold a password.

        Returns
        -------
        str
            For example ``<App on RedisBackend>``.
        """
        return f"<App on {type(self.backend).__name__}>"

    def all_queues(self) -> dict[str, Queue]:
        """Collect the queues of all routers.

        Returns
        -------
        dict[str, Queue]
            Queues by full name, in the order of their declaration.

        Raises
        ------
        ConfigError
            If two routers define the same full name.
        """
        found: dict[str, Queue] = {}
        for router in self.walk():
            for queue in router.own_queues:
                if queue.name in found:
                    raise ConfigError(f"two queues are named {queue.name!r}")
                found[queue.name] = queue
        return found

    def all_tasks(self) -> dict[str, AnyTask]:
        """Collect the tasks of all queues.

        Returns
        -------
        dict[str, AnyTask]
            Tasks by full name.

        Raises
        ------
        ConfigError
            If two tasks have the same full name: a worker could not tell their messages apart.
        """
        found: dict[str, AnyTask] = {}
        for queue in self.all_queues().values():
            for task in queue.tasks:
                if task.name in found:
                    raise ConfigError(f"two tasks are named {task.name!r}; pass name=... to one of them")
                found[task.name] = task
        return found

    async def run_worker(
        self,
        queues: Sequence[str] | None = None,
        *,
        burst: bool = False,
        lease: float = 30.0,
        grace: float = 30.0,
        stop: asyncio.Event | None = None,
    ) -> None:
        """Process tasks in the current event loop.

        Leaves the connections open, because other code in this loop may use them; call
        :meth:`close` at the end.

        Parameters
        ----------
        queues : Sequence[str] | None
            Full names of the queues to serve. None means all.
        burst : bool
            Return when nothing is ready to run. Delayed tasks are not waited for.
        lease : float
            Seconds of silence after which other workers consider this one lost.
        grace : float
            Seconds to finish running tasks after `stop`. The rest goes back to the queues.
        stop : asyncio.Event | None
            Set it to shut the worker down.

        Raises
        ------
        ConfigError
            If a queue is unknown or names clash.
        """
        from .worker import Worker  # a cycle: the worker needs App for its types

        await Worker(self, queues, burst=burst, lease=lease, grace=grace, stop=stop).run()

    async def close(self) -> None:
        """Close the connections opened in the current event loop."""
        await self.backend.close()

    async def requeue_dead(self, queue: str, ids: Collection[str] | None = None) -> int:
        """Give dead letters a fresh set of attempts.

        Parameters
        ----------
        queue : str
            Full queue name.
        ids : Collection[str] | None
            Letters to move. None means all of them.

        Returns
        -------
        int
            How many were moved.

        Raises
        ------
        SerializationError
            If a letter is not a valid message. The ones before it are moved already.
        """
        moved = 0
        for letter in await self.backend.dead_letters(queue, limit=10_000):
            if ids is not None and letter.id not in ids:
                continue
            message = dataclasses.replace(Message.loads(letter.payload), attempt=1)
            record = message.id if message.keep_result else None
            moved += await self.backend.revive(queue, letter.id, message.dumps(), record)
        return moved

    @contextmanager
    def test_mode(self) -> Generator[MemoryBackend, None, None]:
        """Swap the backend for an empty in-memory one, so tests need no server.

        Yields
        ------
        MemoryBackend
            The temporary backend, for checking what was enqueued.
        """
        original, memory = self.backend, MemoryBackend()
        self.backend = memory
        try:
            yield memory
        finally:
            self.backend = original
