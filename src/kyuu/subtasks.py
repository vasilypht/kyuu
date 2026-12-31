"""Tasks created by a running task, linked to it, and optionally waited for.

A parent may run again after a crash or an error, and must not repeat the work of its children.
So the id of a child is derived from the parent and the call, and the backend keeps a record
under this id::

    spawn ──> pending ──child succeeded──> succeeded, kept for `result_ttl`
                 ^  │
                 │  └────child failed────> failed, kept for `result_ttl`
                 └──────spawned again──────────┘

A repeated spawn finds the record. It attaches to a pending or succeeded child, and starts a
failed one anew, because otherwise retrying the parent would be pointless.
"""

import asyncio
import hashlib
import json
import urllib.parse
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from types import TracebackType
from typing import TYPE_CHECKING, Any, Protocol, Self, cast, overload

from .errors import ChildFailed, ResultExpired
from .message import JSONValue

if TYPE_CHECKING:
    from .backends import Backend, Record
    from .routing import AnyTask, Queue, Task

# Id of the task that is running in the current context. Ordinary `enqueue` calls read it too.
current_task_id: ContextVar[str | None] = ContextVar("kyuu_current_task_id", default=None)

# Spawns a group sends at the same time. More would only wait for connections.
_PARALLEL_SPAWNS = 20

# A thread must not hang forever on a worker that is shutting down.
_SYNC_SPAWN_TIMEOUT = 60.0


@dataclass(frozen=True, slots=True)
class SpawnOptions:
    """Settings of one spawn.

    Attributes
    ----------
    key : str | None
        Identifies the child within its parent instead of the arguments.
    delay : float
        Seconds before the child may start.
    queue : Queue | None
        Queue to use instead of the default one of the task.
    headers : Mapping[str, str] | None
        Metadata of the message.
    result_ttl : float | None
        Seconds to keep the result. None uses the setting of the task.
    """

    key: str | None = None
    delay: float = 0
    queue: "Queue | None" = None
    headers: Mapping[str, str] | None = None
    result_ttl: float | None = None


class Waiter(Protocol):
    """What the worker provides for waiting."""

    async def __call__(self, queue: str, id_: str) -> "Record | None":
        """Wait until a child finishes.

        Parameters
        ----------
        queue : str
            Queue of the child.
        id_ : str
            Its id.

        Returns
        -------
        Record | None
            Its finished record, or None if there is no record any more.
        """
        ...


class Pause(Protocol):
    """Lets a waiting parent give its place in the queue to others."""

    def suspend(self) -> None:
        """Free the concurrency slot and stop the timeout."""

    async def resume(self) -> None:
        """Take a slot again and restart the timeout."""


class Scope:
    """Creates and awaits the children of one attempt of a task. Provided by the worker.

    Parameters
    ----------
    parent_id : str
        Id of the running task.
    backend : Backend
        Where to send the children.
    wait : Waiter
        Waits for one child.
    pause : Pause
        Slot of the parent.
    """

    def __init__(self, parent_id: str, backend: "Backend", wait: Waiter, pause: Pause) -> None:
        super().__init__()
        self._parent_id: str = parent_id
        self._backend: Backend = backend
        self._wait: Waiter = wait
        self._pause: Pause = pause
        self._loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
        self._calls: dict[str, int] = {}

    def _child_id(self, task: str, args: list[JSONValue], kwargs: dict[str, JSONValue], key: str | None) -> str:
        """Choose an id that will be the same when the parent runs again.

        Based on the call and not on its order, so that parallel branches of the parent and a
        changed set of children do not mix results up.

        Parameters
        ----------
        task : str
            Full task name.
        args : list[JSONValue]
            Encoded positional arguments.
        kwargs : dict[str, JSONValue]
            Encoded keyword arguments.
        key : str | None
            Explicit key from the options.

        Returns
        -------
        str
            Id of the parent plus a suffix.

        Raises
        ------
        ValueError
            If the key was used in this attempt already.
        """
        if key is not None:
            # Dots separate the levels of an id.
            suffix = "key-" + urllib.parse.quote(key, safe="").replace(".", "%2E")
        else:
            call = json.dumps([task, args, kwargs], sort_keys=True, ensure_ascii=False)
            suffix = hashlib.sha256(call.encode()).hexdigest()[:16]
        number = self._calls.get(suffix, 0) + 1
        if key is not None and number > 1:
            raise ValueError(f"subtask key {key!r} is already used in this task; keys must be unique within a parent")
        self._calls[suffix] = number
        return f"{self._parent_id}.{suffix}" + (f"-{number}" if number > 1 else "")

    def prepare(
        self, task: "AnyTask", args: Sequence[object], kwargs: Mapping[str, object], options: SpawnOptions
    ) -> "tuple[Subtask[object], Callable[[], Awaitable[bool]]]":
        """Check a call and build its message without sending it.

        Parameters
        ----------
        task : AnyTask
            Task to run.
        args : Sequence[object]
            Positional arguments.
        kwargs : Mapping[str, object]
            Keyword arguments.
        options : SpawnOptions
            Settings of the call.

        Returns
        -------
        tuple[Subtask[object], Callable[[], Awaitable[bool]]]
            The handle, and a function that sends the message.
        """
        call = task.options(delay=options.delay, queue=options.queue, headers=options.headers)
        message, payload = call.build_child(
            args, kwargs, lambda a, k: self._child_id(task.name, a, k, options.key), options.result_ttl
        )
        subtask: Subtask[object] = Subtask(message.id, message.task, message.queue, self, task)
        return subtask, lambda: self._backend.spawn(message.queue, payload, message.id, options.delay)

    async def spawn(
        self, task: "AnyTask", args: Sequence[object], kwargs: Mapping[str, object], options: SpawnOptions
    ) -> "Subtask[object]":
        """Create a child, or attach to the one that an earlier attempt has created.

        Parameters
        ----------
        task : AnyTask
            Task to run.
        args : Sequence[object]
            Positional arguments.
        kwargs : Mapping[str, object]
            Keyword arguments.
        options : SpawnOptions
            Settings of the call.

        Returns
        -------
        Subtask[object]
            Handle of the child.
        """
        subtask, send = self.prepare(task, args, kwargs, options)
        _ = await send()
        return subtask

    def spawn_sync(
        self, task: "AnyTask", args: Sequence[object], kwargs: Mapping[str, object], options: SpawnOptions
    ) -> str:
        """Do the same as :meth:`spawn` from the thread of a sync task.

        Parameters
        ----------
        task : AnyTask
            Task to run.
        args : Sequence[object]
            Positional arguments.
        kwargs : Mapping[str, object]
            Keyword arguments.
        options : SpawnOptions
            Settings of the call.

        Returns
        -------
        str
            Id of the child.

        Raises
        ------
        RuntimeError
            If called in the event loop, which it would block.
        """
        try:
            _ = asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError("spawn_sync() is for sync tasks; use `await ctx.spawn(...)` in async ones")
        # Built here, so that middleware sees the context variables of the task.
        subtask, send = self.prepare(task, args, kwargs, options)

        async def run() -> None:
            """Send the message in the event loop of the worker."""
            _ = await send()

        asyncio.run_coroutine_threadsafe(run(), self._loop).result(_SYNC_SPAWN_TIMEOUT)
        return subtask.id

    async def wait(self, subtasks: "Sequence[Subtask[object]]") -> None:
        """Wait until all the children finish, successfully or not.

        Parameters
        ----------
        subtasks : Sequence[Subtask[object]]
            Children. Their outcomes are stored in them.
        """
        waiting = [subtask for subtask in subtasks if not subtask.done]
        if not waiting:
            return
        self._pause.suspend()
        try:
            records = await asyncio.gather(*(self._wait(subtask.queue, subtask.id) for subtask in waiting))
        finally:
            await self._pause.resume()
        for subtask, record in zip(waiting, records, strict=True):
            subtask.finish(record)


class Subtask[T]:
    """A handle to a child task.

    Parameters
    ----------
    id : str
        Task id.
    task : str
        Full task name.
    queue : str
        Full queue name.
    scope : Scope
        Attempt that has created it.
    definition : AnyTask
        The task, for decoding the result.

    Attributes
    ----------
    id : str
        Task id, the same when the parent runs again.
    task : str
        Full task name.
    queue : str
        Full queue name.
    done : bool
        Whether the outcome is known here. Changes only by waiting.
    """

    def __init__(self, id: str, task: str, queue: str, scope: Scope, definition: "AnyTask") -> None:
        super().__init__()
        self.id: str = id
        self.task: str = task
        self.queue: str = queue
        self.done: bool = False
        self._scope: Scope = scope
        self._definition: AnyTask = definition
        self._record: Record | None = None

    def finish(self, record: "Record | None") -> None:
        """Store the outcome. Called by the scope.

        Parameters
        ----------
        record : Record | None
            Finished record, or None if it is gone.
        """
        self._record = record
        self.done = True

    async def result(self) -> T:
        """Wait for the child and return its result.

        The parent does not count towards the concurrency of its queue meanwhile, and its timeout
        stands still. Use :func:`asyncio.timeout` to limit the waiting itself.

        Returns
        -------
        T
            What the child has returned.

        Raises
        ------
        ChildFailed
            If the child ran out of attempts or was rejected.
        ResultExpired
            If the result is not stored any more.
        """
        await self._scope.wait([self])
        return self.value

    @property
    def value(self) -> T:
        """The result of a finished child. Raises like :meth:`result`, and RuntimeError before that."""
        if not self.done:
            raise RuntimeError(f"subtask {self.task} is not finished; await result() or leave the group first")
        if self._record is None:
            raise ResultExpired(self.id, self.task)
        if self._record.status == "failed":
            raise ChildFailed(self.id, self.task, self._record.payload)
        return cast("T", self._definition.codec.load_result(self._record.payload))


@dataclass(frozen=True, slots=True)
class Spawner:
    """Spawns with changed settings. Created by :meth:`Context.options`.

    Attributes
    ----------
    scope : Scope
        Attempt that creates the children.
    settings : SpawnOptions
        Settings of the calls.
    """

    scope: Scope
    settings: SpawnOptions

    # Two overloads, because mypy cannot infer T from a union with Awaitable[T].
    @overload
    async def spawn[**C, **P, T](
        self, task: "Task[C, P, Awaitable[T]]", /, *args: P.args, **kwargs: P.kwargs
    ) -> Subtask[T]: ...
    @overload
    async def spawn[**C, **P, T](self, task: "Task[C, P, T]", /, *args: P.args, **kwargs: P.kwargs) -> Subtask[T]: ...
    async def spawn(self, task: Any, /, *args: Any, **kwargs: Any) -> Subtask[Any]:  # overloads are precise
        """Create a child. See :meth:`Context.spawn`.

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
            Handle of the child.
        """
        return await self.scope.spawn(task, args, kwargs, self.settings)

    def spawn_sync[**P](self, task: "Task[..., P, object]", /, *args: P.args, **kwargs: P.kwargs) -> str:
        """Create a child from a sync task. See :meth:`Context.spawn_sync`.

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
            Id of the child.
        """
        return self.scope.spawn_sync(task, args, kwargs, self.settings)


@dataclass(slots=True)
class _Members:
    """Children of a group, shared by its views with different options.

    Attributes
    ----------
    subtasks : list[Subtask[object]]
        Handles in the order of spawning.
    sending : list[asyncio.Task[None]]
        Messages on their way to the backend.
    limit : asyncio.Semaphore
        Bounds the number of parallel sends.
    open : bool
        Whether the ``async with`` block is running.
    """

    subtasks: list[Subtask[object]] = field(default_factory=list)
    sending: list[asyncio.Task[None]] = field(default_factory=list)
    limit: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(_PARALLEL_SPAWNS))
    open: bool = False


class Group:
    """Children that are waited for together, like :class:`asyncio.TaskGroup`.

    Leaving the block waits for all children. If some failed, it raises an ``ExceptionGroup`` of
    :class:`ChildFailed` after the others finish. An exception inside the block leaves it at once;
    the children keep running, and the next attempt of the parent attaches to them.

    Parameters
    ----------
    scope : Scope
        Attempt that creates the children.
    settings : SpawnOptions
        Settings of the calls.
    members : _Members | None
        Children to share with another view. None starts a new group.
    """

    def __init__(self, scope: Scope, settings: SpawnOptions, members: _Members | None = None) -> None:
        super().__init__()
        self._scope: Scope = scope
        self._settings: SpawnOptions = settings
        self._members: _Members = members or _Members()

    async def __aenter__(self) -> Self:
        """Open the group.

        Returns
        -------
        Self
            The group.
        """
        self._members.open = True
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        """Finish sending, then wait for the children unless the block has failed.

        Parameters
        ----------
        exc_type : type[BaseException] | None
            Type of the exception from the block.
        exc : BaseException | None
            The exception itself.
        traceback : TracebackType | None
            Its traceback.

        Raises
        ------
        ExceptionGroup
            If some children have failed.
        """
        self._members.open = False
        sent = await asyncio.gather(*self._members.sending, return_exceptions=True)
        if exc is not None:
            return
        for problem in sent:
            if problem is not None:
                raise problem
        subtasks = self._members.subtasks
        await self._scope.wait(subtasks)
        errors: list[Exception] = []
        for subtask in subtasks:
            try:
                _ = subtask.value
            except Exception as error:
                errors.append(error)
        if errors:
            raise ExceptionGroup(f"{len(errors)} of {len(subtasks)} subtasks failed", errors)

    def options(
        self,
        *,
        key: str | None = None,
        delay: float = 0,
        queue: "Queue | None" = None,
        headers: Mapping[str, str] | None = None,
        result_ttl: float | None = None,
    ) -> "Group":
        """Change settings for one call: ``group.options(key="720p").spawn(...)``.

        Parameters
        ----------
        key : str | None
            See :meth:`Context.options`.
        delay : float
            Seconds before the child may start.
        queue : Queue | None
            Another queue of the same App.
        headers : Mapping[str, str] | None
            Metadata of the message.
        result_ttl : float | None
            Seconds to keep the result.

        Returns
        -------
        Group
            The same group with other settings.
        """
        settings = SpawnOptions(key, delay, queue, headers, result_ttl)
        return Group(self._scope, settings, self._members)

    # Two overloads, because mypy cannot infer T from a union with Awaitable[T].
    @overload
    def spawn[**C, **P, T](
        self, task: "Task[C, P, Awaitable[T]]", /, *args: P.args, **kwargs: P.kwargs
    ) -> Subtask[T]: ...
    @overload
    def spawn[**C, **P, T](self, task: "Task[C, P, T]", /, *args: P.args, **kwargs: P.kwargs) -> Subtask[T]: ...
    def spawn(self, task: Any, /, *args: Any, **kwargs: Any) -> Subtask[Any]:  # overloads are precise
        """Create a child. Sends it in the background, so there is nothing to await.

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
            Handle whose ``value`` is available after the block.

        Raises
        ------
        RuntimeError
            If the group is not open.
        """
        if not self._members.open:
            raise RuntimeError("spawn() works only inside `async with ctx.group() as group:`")
        subtask, send = self._scope.prepare(task, args, kwargs, self._settings)

        async def run() -> None:
            """Send the message when there is a free place."""
            async with self._members.limit:
                _ = await send()

        self._members.subtasks.append(subtask)
        self._members.sending.append(asyncio.create_task(run()))
        return subtask
