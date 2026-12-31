from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

from .backends import Backend, MemoryBackend, from_url
from .errors import ConfigError
from .message import Message
from .middleware import Middleware
from .retry import Retry
from .routing import UNSET, Lifespan, Queue, Router, Task, Unset


class App(Router):
    """The root router plus a backend. Connections are opened on first use."""

    _is_root = True

    def __init__(
        self,
        backend: str | Backend,
        *,
        lifespan: Lifespan | None = None,
        middlewares: Sequence[Middleware] = (),
        retry: Retry | Unset = UNSET,
        timeout: float | Unset | None = UNSET,
    ) -> None:
        super().__init__(lifespan=lifespan, middlewares=middlewares, retry=retry, timeout=timeout)
        self.backend = from_url(backend) if isinstance(backend, str) else backend

    def all_queues(self) -> dict[str, Queue]:
        found: dict[str, Queue] = {}
        for router in self.walk():
            for queue in router.own_queues:
                if queue.name in found:
                    raise ConfigError(f"two queues are named {queue.name!r}")
                found[queue.name] = queue
        return found

    def all_tasks(self) -> dict[str, Task[Any, Any, Any]]:
        found: dict[str, Task[Any, Any, Any]] = {}
        for queue in self.all_queues().values():
            for task in queue.tasks:
                if task.name in found:
                    raise ConfigError(
                        f"two tasks are named {task.name!r}; pass name=... to one of them"
                    )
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
        """Process tasks until `stop` is set or, with `burst`, until nothing is ready to run."""
        from .worker import Worker

        await Worker(self, queues, burst=burst, lease=lease, grace=grace, stop=stop).run()

    async def close(self) -> None:
        """Close the connections opened in the current event loop."""
        await self.backend.close()

    async def requeue_dead(self, queue: str, ids: Sequence[str] | None = None) -> int:
        """Give dead letters a fresh set of attempts. Returns how many were moved."""
        moved = 0
        for letter in await self.backend.dead_letters(queue, limit=10_000):
            if ids is not None and letter.id not in ids:
                continue
            message = dataclasses.replace(Message.loads(letter.payload), attempt=1)
            moved += await self.backend.revive(queue, letter.id, message.dumps())
        return moved

    @contextmanager
    def test_mode(self) -> Iterator[MemoryBackend]:
        """Swap the backend for an empty in-memory one, so tests need no server."""
        original, memory = self.backend, MemoryBackend()
        self.backend = memory
        try:
            yield memory
        finally:
            self.backend = original
