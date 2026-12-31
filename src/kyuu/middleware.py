from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from .context import Context
from .message import Message

CallNext = Callable[[Context[Any]], Awaitable[Any]]


class Middleware:
    """Override the hooks you need. Order: app, router, queue, task, from outside to inside."""

    def on_enqueue(self, message: Message) -> None:
        """Runs in the process that enqueues. Synchronous so it works for `enqueue_sync` too."""

    async def on_execute(self, ctx: Context[Any], call_next: CallNext) -> Any:
        """Runs in the worker around every attempt."""
        return await call_next(ctx)
