"""What a running task knows about itself."""

from collections.abc import Awaitable, Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, overload

from structlog.stdlib import BoundLogger

from .subtasks import Group, Scope, Spawner, SpawnOptions, Subtask

if TYPE_CHECKING:
    from .routing import Queue, Task


@dataclass(frozen=True, slots=True)
class Context[S]:
    """Passed to a task whose first parameter is annotated with ``Context[...]``.

    Frozen, which also makes it covariant: a function that accepts ``Context[object]``, such as a
    middleware, works for tasks with any state.

    Attributes
    ----------
    id : str
        Task id, the same for all attempts.
    task : str
        Full task name.
    queue : str
        Full name of the queue the task was sent to.
    attempt : int
        Number of the current attempt, from 1.
    max_attempts : int
        The limit from the retry policy.
    enqueued_at : float
        Unix time of the first enqueueing, by the clock of the sender.
    args : list[object]
        Decoded positional arguments, without the context.
    kwargs : dict[str, object]
        Decoded keyword arguments.
    headers : dict[str, str]
        Metadata of the message.
    state : S
        What the lifespan of the nearest router yielded, or None without a lifespan.
    app_state : object
        What the lifespan of the App yielded, or None.
    log : BoundLogger
        Logger named after the task. Its records carry the id, queue and attempt.
    parent : str | None
        Id of the task that has created this one.
    scope : Scope | None
        Internal: creates subtasks. None outside a worker.
    """

    id: str
    task: str
    queue: str
    attempt: int
    max_attempts: int
    enqueued_at: float
    args: list[object]
    kwargs: dict[str, object]
    headers: dict[str, str]
    state: S
    app_state: object
    log: BoundLogger
    parent: str | None = None
    scope: Scope | None = field(default=None, repr=False, compare=False)

    def options(
        self,
        *,
        key: str | None = None,
        delay: float = 0,
        queue: "Queue | None" = None,
        headers: Mapping[str, str] | None = None,
        result_ttl: float | None = None,
    ) -> Spawner:
        """Change settings for one subtask: ``ctx.options(result_ttl=60).spawn(...)``.

        Parameters
        ----------
        key : str | None
            Identifies the subtask within this task. By default the arguments do, so a key is
            needed when they differ between attempts, for example contain the current time.
        delay : float
            Seconds before the subtask may start.
        queue : Queue | None
            Another queue of the same App.
        headers : Mapping[str, str] | None
            Metadata for middleware and ``ctx.headers``.
        result_ttl : float | None
            Seconds to keep the result after the subtask finishes. None uses the setting of the
            task, its queue or its routers.

        Returns
        -------
        Spawner
            Object with the same ``spawn`` and ``spawn_sync``.

        Raises
        ------
        RuntimeError
            If the context was not created by a worker.
        """
        if self.scope is None:
            raise RuntimeError("subtasks need a worker; in tests use app.test_mode() and run_worker(burst=True)")
        return Spawner(self.scope, SpawnOptions(key, delay, queue, headers, result_ttl))

    # Two overloads, because mypy cannot infer T from a union with Awaitable[T].
    @overload
    async def spawn[**C, **P, T](
        self, task: "Task[C, P, Awaitable[T]]", /, *args: P.args, **kwargs: P.kwargs
    ) -> Subtask[T]: ...
    @overload
    async def spawn[**C, **P, T](self, task: "Task[C, P, T]", /, *args: P.args, **kwargs: P.kwargs) -> Subtask[T]: ...
    async def spawn(self, task: Any, /, *args: Any, **kwargs: Any) -> Subtask[Any]:  # overloads are precise
        """Create a subtask whose result can be awaited.

        When this task runs again after a failure, the same call attaches to the subtask that
        exists already, unless that one has failed.

        Parameters
        ----------
        task : Any
            Task to run.
        *args : Any
            Arguments of the task without the context.
        **kwargs : Any
            Arguments of the task.

        Returns
        -------
        Subtask[Any]
            Handle of the subtask. Waiting is optional.
        """
        return await self.options().spawn(task, *args, **kwargs)

    def spawn_sync[**P](self, task: "Task[..., P, object]", /, *args: P.args, **kwargs: P.kwargs) -> str:
        """Create a subtask from a sync task. It cannot be awaited: that would block a thread.

        Parameters
        ----------
        task : Task[..., P, object]
            Task to run.
        *args : P.args
            Arguments of the task without the context.
        **kwargs : P.kwargs
            Arguments of the task.

        Returns
        -------
        str
            Id of the subtask.
        """
        return self.options().spawn_sync(task, *args, **kwargs)

    def group(self) -> Group:
        """Create subtasks and wait for all of them: ``async with ctx.group() as group:``.

        Returns
        -------
        Group
            The group. Its ``spawn`` needs no ``await``.
        """
        return Group(self.options().scope, SpawnOptions())
