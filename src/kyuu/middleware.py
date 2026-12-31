"""Hooks around enqueueing and running tasks."""

from collections.abc import Awaitable, Callable

from .context import Context
from .message import Message

type CallNext = Callable[[Context[object]], Awaitable[object]]


class Middleware:
    """Base class with hooks that do nothing: override the ones you need.

    Middleware runs from outside to inside in the order app, router, queue, task.
    """

    def on_enqueue(self, message: Message) -> None:
        """Inspect or change a message in the process that sends it.

        Synchronous on purpose: ``enqueue_sync`` has no event loop to run a coroutine in.

        Parameters
        ----------
        message : Message
            The message about to be sent. An exception cancels the sending.
        """

    async def on_execute(self, ctx: Context[object], call_next: CallNext) -> object:
        """Wrap one attempt in the worker. Runs again for every retry.

        Parameters
        ----------
        ctx : Context[object]
            Context of the attempt.
        call_next : CallNext
            The next middleware or the task itself. Not calling it skips the task, which then
            counts as succeeded.

        Returns
        -------
        object
            The result of the task.
        """
        return await call_next(ctx)
