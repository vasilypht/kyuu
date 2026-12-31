"""Declaring work: routers own queues, queues own tasks, and tasks can be enqueued.

Names and settings are resolved through the chain of routers when they are needed, not when they
are declared: a module defines its router first and the App includes it later::

    App ──> Router("billing") ──> Queue("invoices") ──> Task(charge)
    queue name: billing.invoices        task name: billing.charge
    settings:   task, else queue, else routers from inside to outside, else defaults
"""

import functools
import inspect
import re
import typing
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Concatenate, Final, cast, overload, override

from .codec import Codec
from .context import Context
from .errors import ConfigError, NotBoundError, SerializationError
from .message import JSONValue, Message
from .middleware import Middleware
from .retry import Retry
from .subtasks import current_task_id

if TYPE_CHECKING:
    from .app import App

type Lifespan = Callable[[], AbstractAsyncContextManager[object]]
type AnyTask = Task[..., ..., object]


class Unset:
    """Type of :data:`UNSET`, which tells "not configured here" from an explicit None."""

    @override
    def __repr__(self) -> str:
        """Return the name of the constant, which reads better in signatures.

        Returns
        -------
        str
            ``"UNSET"``.
        """
        return "UNSET"


UNSET: Final = Unset()

DEFAULT_RETRY = Retry()
DEFAULT_TIMEOUT = 600.0
DEFAULT_CONCURRENCY = 10
DEFAULT_RESULT_TTL = 24 * 60 * 60.0

_NAME = re.compile(r"[A-Za-z0-9_\-]+(\.[A-Za-z0-9_\-]+)*")


def _check_name(kind: str, name: str) -> str:
    """Reject names that would be ambiguous in the CLI or in Redis keys.

    Parameters
    ----------
    kind : str
        What is being named, used only in the error message.
    name : str
        Name to check.

    Returns
    -------
    str
        The same name.

    Raises
    ------
    ConfigError
        If the name has other characters than letters, digits, ``_``, ``-`` and inner dots.
    """
    if not _NAME.fullmatch(name):
        raise ConfigError(f"invalid {kind} {name!r}: use letters, digits, '_' and '-', separated by dots")
    return name


def _check_ttl[V: float | Unset | None](value: V) -> V:
    """Reject a lifetime that would delete a result before anybody reads it.

    Parameters
    ----------
    value : V
        Seconds, None, or not set.

    Returns
    -------
    V
        The same value.

    Raises
    ------
    ConfigError
        If the number is not positive.
    """
    if isinstance(value, int | float) and value <= 0:
        raise ConfigError(f"result_ttl must be positive, got {value}; None keeps results forever")
    return value


def _first_set[V](values: Iterable[V | Unset], default: V) -> V:
    """Pick the setting closest to the task.

    Parameters
    ----------
    values : Iterable[V | Unset]
        Settings from inside to outside.
    default : V
        Used when none of them is set.

    Returns
    -------
    V
        The setting. None is a valid one.
    """
    for value in values:
        if not isinstance(value, Unset):
            return value
    return default


def _takes_context(fn: Callable[..., object]) -> bool:
    """Check whether the first parameter of a function is annotated with ``Context``.

    Parameters
    ----------
    fn : Callable[..., object]
        Function of a task.

    Returns
    -------
    bool
        True if the worker has to pass the context.
    """
    first = next(iter(inspect.signature(fn).parameters.values()), None)
    if first is None:
        return False
    annotation: object
    try:
        annotation = typing.get_type_hints(fn).get(first.name)
    except Exception:  # names under TYPE_CHECKING or defined later: fall back to the source text
        annotation = first.annotation
    if isinstance(annotation, str):
        return re.match(r"([\w.]+\.)?Context(\[|$)", annotation) is not None
    return annotation is Context or typing.get_origin(annotation) is Context


@dataclass(frozen=True, slots=True)
class Job:
    """A handle to an enqueued task.

    Attributes
    ----------
    id : str
        Task id, the same as ``ctx.id`` and ``task_id`` in the logs.
    task : str
        Full task name.
    queue : str
        Full queue name.
    """

    id: str
    task: str
    queue: str


class Task[**C, **P, T]:
    """A function registered in a queue.

    Calling the task runs the function right here; ``enqueue`` sends it to a worker. `C` are the
    parameters of the function, and `P` are the same ones without the context.

    Parameters
    ----------
    fn : Callable[C, T]
        Sync or async function.
    queue : Queue
        Queue the task goes to by default.
    name : str | None
        Name inside the router. None takes it from the function. Renaming a task orphans its
        messages that are still in the queue.
    retry : Retry | Unset
        Retry policy, inherited when unset.
    timeout : float | None | Unset
        Seconds one attempt may take, None for no limit, inherited when unset.
    result_ttl : float | None | Unset
        Seconds to keep the result when the task runs as a subtask, None for no limit, inherited
        when unset.
    middlewares : Sequence[Middleware]
        Innermost middleware.

    Attributes
    ----------
    home : Queue
        The queue from the parameters.
    local_name : str
        Name without the prefixes of routers.
    takes_context : bool
        Whether the function expects a context as its first argument.
    is_async : bool
        Whether the function is a coroutine function. Others run in threads.
    middlewares : tuple[Middleware, ...]
        Middleware of this task only.
    codec : Codec
        Converter of the arguments.
    """

    def __init__(
        self,
        fn: Callable[C, T],
        queue: "Queue",
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036 - "a number, no limit, or not set"
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
        middlewares: Sequence[Middleware] = (),
    ) -> None:
        super().__init__()
        self._fn: Callable[C, T] = fn
        self.home: Final[Queue] = queue
        self.local_name: Final[str] = _check_name("task name", name or getattr(fn, "__name__", ""))
        self.takes_context: Final[bool] = _takes_context(fn)
        self.is_async: Final[bool] = inspect.iscoroutinefunction(fn)
        self._retry: Retry | Unset = retry
        self._timeout: float | Unset | None = timeout
        self._result_ttl: float | Unset | None = _check_ttl(result_ttl)
        self.middlewares: Final[tuple[Middleware, ...]] = tuple(middlewares)
        signature = inspect.signature(fn)
        if self.takes_context:
            signature = signature.replace(parameters=list(signature.parameters.values())[1:])
        self._signature: inspect.Signature = signature
        self.codec: Final[Codec] = Codec(fn, signature)
        _ = functools.update_wrapper(self, fn)

    def __call__(self, *args: C.args, **kwargs: C.kwargs) -> T:
        """Run the function in place, without a queue, retries or middleware.

        Parameters
        ----------
        *args : C.args
            Arguments of the function, the context included.
        **kwargs : C.kwargs
            Arguments of the function.

        Returns
        -------
        T
            What the function returns; a coroutine for an async one.
        """
        return self._fn(*args, **kwargs)

    @override
    def __repr__(self) -> str:
        """Show the full name.

        Returns
        -------
        str
            For example ``<Task billing.charge>``.
        """
        return f"<Task {self.name}>"

    @property
    def fn(self) -> Callable[C, T]:
        """The original function."""
        return self._fn

    @property
    def name(self) -> str:
        """Full name, with the prefixes of routers."""
        return self.home.router.qualify(self.local_name)

    @property
    def retry(self) -> Retry:
        """Retry policy in effect."""
        return _first_set([self._retry], self.home.effective_retry)

    @property
    def timeout(self) -> float | None:
        """Time limit in effect, in seconds. None means no limit."""
        return _first_set([self._timeout], self.home.effective_timeout)

    @property
    def result_ttl(self) -> float | None:
        """Lifetime of results in effect, in seconds. None means no limit."""
        return _first_set([self._result_ttl], self.home.effective_result_ttl)

    def middleware_chain(self) -> list[Middleware]:
        """Collect the middleware that applies to this task.

        Returns
        -------
        list[Middleware]
            From outside to inside: app, routers, queue, task.
        """
        outer = [m for router in reversed(list(self.home.router.lineage())) for m in router.middlewares]
        return [*outer, *self.home.middlewares, *self.middlewares]

    def options(
        self, *, delay: float = 0, queue: "Queue | None" = None, headers: Mapping[str, str] | None = None
    ) -> "Call[P]":
        """Change settings for one call: ``task.options(delay=60).enqueue(...)``.

        Parameters
        ----------
        delay : float
            Seconds before the task may start.
        queue : Queue | None
            Another queue of the same App. None keeps the default one.
        headers : Mapping[str, str] | None
            Metadata for middleware and ``ctx.headers``.

        Returns
        -------
        Call[P]
            Object with the same ``enqueue`` and ``enqueue_sync``.
        """
        return Call(self, delay=delay, queue=queue, headers=headers)

    async def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        """Send the task to its queue.

        Parameters
        ----------
        *args : P.args
            Arguments of the function without the context.
        **kwargs : P.kwargs
            Arguments of the function.

        Returns
        -------
        Job
            Handle of the new task.

        Raises
        ------
        TypeError
            If the arguments do not match the signature.
        SerializationError
            If a value would not reach the worker unchanged.
        NotBoundError
            If the router is not included into an App.
        """
        return await Call[P](self).enqueue(*args, **kwargs)

    def enqueue_sync(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        """Do the same as :meth:`enqueue` without an event loop: Django, Flask, scripts, sync tasks.

        Parameters
        ----------
        *args : P.args
            Arguments of the function without the context.
        **kwargs : P.kwargs
            Arguments of the function.

        Returns
        -------
        Job
            Handle of the new task.
        """
        return Call[P](self).enqueue_sync(*args, **kwargs)

    def dump_arguments(
        self, args: Sequence[object], kwargs: Mapping[str, object]
    ) -> tuple[list[JSONValue], dict[str, JSONValue]]:
        """Check and encode arguments, so that mistakes surface here and not later in a worker.

        Parameters
        ----------
        args : Sequence[object]
            Positional arguments without the context.
        kwargs : Mapping[str, object]
            Keyword arguments.

        Returns
        -------
        tuple[list[JSONValue], dict[str, JSONValue]]
            Encoded arguments.

        Raises
        ------
        TypeError
            If the arguments do not match the signature.
        SerializationError
            If a value would not reach the worker unchanged.
        """
        try:
            _ = self._signature.bind(*args, **kwargs)
        except TypeError as exc:
            raise TypeError(f"{self.local_name}: {exc}") from None
        try:
            return self.codec.dump(args, kwargs)
        except SerializationError as exc:
            raise SerializationError(f"{self.local_name}: {exc}") from exc.__cause__


class Call[**P]:
    """A task with settings for one call. Created by :meth:`Task.options`.

    Parameters
    ----------
    task : Task[..., P, object]
        Task to send.
    delay : float
        Seconds before it may start.
    queue : Queue | None
        Queue to use instead of the default one.
    headers : Mapping[str, str] | None
        Metadata of the message.
    """

    def __init__(
        self,
        task: Task[..., P, object],
        *,
        delay: float = 0,
        queue: "Queue | None" = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__()
        self._task: Task[..., P, object] = task
        self._delay: float = delay
        self._queue: Queue = queue or task.home
        self._headers: dict[str, str] = dict(headers or {})

    def _build(self, args: Sequence[object], kwargs: Mapping[str, object]) -> "tuple[App, Message]":
        """Build the message without passing it through the middleware.

        Parameters
        ----------
        args : Sequence[object]
            Positional arguments.
        kwargs : Mapping[str, object]
            Keyword arguments.

        Returns
        -------
        tuple[App, Message]
            The app to send with, and the message.

        Raises
        ------
        ConfigError
            If the chosen queue belongs to another App.
        """
        json_args, json_kwargs = self._task.dump_arguments(args, kwargs)
        app = self._task.home.router.app
        if self._queue.router.app is not app:
            raise ConfigError(f"queue {self._queue.name!r} belongs to another App")
        message = Message(
            task=self._task.name,
            queue=self._queue.name,
            args=json_args,
            kwargs=json_kwargs,
            headers=dict(self._headers),
            parent=current_task_id.get(),
        )
        return app, message

    def _finish(self, message: Message) -> str:
        """Pass a message through the middleware and encode it.

        Parameters
        ----------
        message : Message
            The message. Middleware may change it.

        Returns
        -------
        str
            Text for the backend.
        """
        for middleware in self._task.middleware_chain():
            middleware.on_enqueue(message)
        return message.dumps()

    def build_child(
        self,
        args: Sequence[object],
        kwargs: Mapping[str, object],
        choose_id: Callable[[list[JSONValue], dict[str, JSONValue]], str],
        result_ttl: float | None,
    ) -> tuple[Message, str]:
        """Build a message for a subtask, whose outcome is recorded.

        Parameters
        ----------
        args : Sequence[object]
            Positional arguments.
        kwargs : Mapping[str, object]
            Keyword arguments.
        choose_id : Callable[[list[JSONValue], dict[str, JSONValue]], str]
            Derives the id from the encoded arguments.
        result_ttl : float | None
            Seconds to keep the outcome. None uses the setting of the task.

        Returns
        -------
        tuple[Message, str]
            The message and its encoded form.
        """
        _, message = self._build(args, kwargs)
        message.id = choose_id(message.args, message.kwargs)
        message.keep_result = True
        message.result_ttl = self._task.result_ttl if result_ttl is None else _check_ttl(result_ttl)
        return message, self._finish(message)

    async def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        """Send the task. See :meth:`Task.enqueue`.

        Parameters
        ----------
        *args : P.args
            Arguments of the function without the context.
        **kwargs : P.kwargs
            Arguments of the function.

        Returns
        -------
        Job
            Handle of the new task.
        """
        app, message = self._build(args, kwargs)
        payload = self._finish(message)
        await app.backend.enqueue(message.queue, payload, self._delay)
        return Job(message.id, message.task, message.queue)

    def enqueue_sync(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        """Send the task without an event loop. See :meth:`Task.enqueue`.

        Parameters
        ----------
        *args : P.args
            Arguments of the function without the context.
        **kwargs : P.kwargs
            Arguments of the function.

        Returns
        -------
        Job
            Handle of the new task.
        """
        app, message = self._build(args, kwargs)
        payload = self._finish(message)
        app.backend.enqueue_sync(message.queue, payload, self._delay)
        return Job(message.id, message.task, message.queue)


class TaskDecorator(typing.Protocol):
    """What ``@queue.task(...)`` with settings returns."""

    @overload
    def __call__[S, **P, T](
        self, fn: Callable[Concatenate[Context[S], P], T], /
    ) -> Task[Concatenate[Context[S], P], P, T]: ...
    @overload
    def __call__[**P, T](self, fn: Callable[P, T], /) -> Task[P, P, T]: ...


class Queue:
    """A named queue with its own concurrency, retries and timeout. Created by :meth:`Router.queue`.

    Parameters
    ----------
    router : Router
        Owner of the queue.
    name : str
        Name inside the router.
    concurrency : int
        How many tasks of this queue one worker process runs at once.
    retry : Retry | Unset
        Default retry policy of its tasks.
    timeout : float | None | Unset
        Default time limit of its tasks.
    result_ttl : float | None | Unset
        Default lifetime of the results of its tasks.
    middlewares : Sequence[Middleware]
        Middleware of its tasks.

    Attributes
    ----------
    router : Router
        Owner of the queue.
    local_name : str
        Name without the prefixes of routers.
    concurrency : int
        The same as the parameter.
    middlewares : tuple[Middleware, ...]
        Middleware of this queue only.
    tasks : list[AnyTask]
        Tasks in the order of their declaration.

    Raises
    ------
    ConfigError
        If the name is invalid or the concurrency is below 1.
    """

    def __init__(
        self,
        router: "Router",
        name: str,
        *,
        concurrency: int = DEFAULT_CONCURRENCY,
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
        middlewares: Sequence[Middleware] = (),
    ) -> None:
        super().__init__()
        if concurrency < 1:
            raise ConfigError(f"concurrency of queue {name!r} must be at least 1, got {concurrency}")
        self.router: Final[Router] = router
        self.local_name: Final[str] = _check_name("queue name", name)
        self.concurrency: Final[int] = concurrency
        self._retry: Retry | Unset = retry
        self._timeout: float | Unset | None = timeout
        self._result_ttl: float | Unset | None = _check_ttl(result_ttl)
        self.middlewares: Final[tuple[Middleware, ...]] = tuple(middlewares)
        self.tasks: Final[list[AnyTask]] = []

    @override
    def __repr__(self) -> str:
        """Show the full name.

        Returns
        -------
        str
            For example ``<Queue billing.invoices>``.
        """
        return f"<Queue {self.name}>"

    @property
    def name(self) -> str:
        """Full name, with the prefixes of routers."""
        return self.router.qualify(self.local_name)

    @property
    def effective_retry(self) -> Retry:
        """Retry policy for tasks that do not set their own."""
        return _first_set([self._retry, *(router.retry for router in self.router.lineage())], DEFAULT_RETRY)

    @property
    def effective_timeout(self) -> float | None:
        """Time limit in seconds for tasks that do not set their own."""
        inherited = (router.timeout for router in self.router.lineage())
        return _first_set([self._timeout, *inherited], DEFAULT_TIMEOUT)

    @property
    def effective_result_ttl(self) -> float | None:
        """Lifetime of results in seconds for tasks that do not set their own."""
        inherited = (router.result_ttl for router in self.router.lineage())
        return _first_set([self._result_ttl, *inherited], DEFAULT_RESULT_TTL)

    @overload
    def task[S, **P, T](
        self, fn: Callable[Concatenate[Context[S], P], T], /
    ) -> Task[Concatenate[Context[S], P], P, T]: ...
    @overload
    def task[**P, T](self, fn: Callable[P, T], /) -> Task[P, P, T]: ...
    @overload
    def task(
        self,
        /,
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
        middlewares: Sequence[Middleware] = (),
    ) -> TaskDecorator: ...

    def task(
        self,
        fn: Callable[..., object] | None = None,
        /,
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
        middlewares: Sequence[Middleware] = (),
    ) -> object:
        """Register a function, as ``@queue.task`` or ``@queue.task(timeout=60)``.

        Parameters
        ----------
        fn : Callable[..., object] | None
            The function, when used without settings.
        name : str | None
            Name inside the router. None takes it from the function.
        retry : Retry | Unset
            Retry policy, inherited when unset.
        timeout : float | None | Unset
            Seconds one attempt may take, None for no limit, inherited when unset.
        result_ttl : float | None | Unset
            Seconds to keep the result when the task runs as a subtask, None for no limit,
            inherited when unset.
        middlewares : Sequence[Middleware]
            Middleware of this task only.

        Returns
        -------
        object
            The task, or a decorator that creates it. See the overloads for exact types.
        """

        def register(fn: Callable[..., object]) -> AnyTask:
            """Create the task and add it to the queue.

            Parameters
            ----------
            fn : Callable[..., object]
                The function.

            Returns
            -------
            AnyTask
                The task.
            """
            task: AnyTask = Task(
                fn, self, name=name, retry=retry, timeout=timeout, result_ttl=result_ttl, middlewares=middlewares
            )
            self.tasks.append(task)
            return task

        return register if fn is None else register(fn)


class Router:
    """A group of queues and tasks that knows nothing about the App it will be part of.

    Parameters
    ----------
    prefix : str
        Added with a dot to the names of queues and tasks. Empty for none.
    lifespan : Lifespan | None
        Creates what tasks find in ``ctx.state``. A worker enters it only if it serves a queue of
        this router or of the ones below. Without it the state of the parent is used.
    middlewares : Sequence[Middleware]
        Middleware of all tasks below.
    retry : Retry | Unset
        Default retry policy of all tasks below.
    timeout : float | None | Unset
        Default time limit of all tasks below.
    result_ttl : float | None | Unset
        Default lifetime of the results of all tasks below.

    Attributes
    ----------
    prefix : str
        The same as the parameter.
    lifespan : Lifespan | None
        The same as the parameter.
    middlewares : tuple[Middleware, ...]
        Middleware of this router only.
    retry : Retry | Unset
        The same as the parameter.
    timeout : float | None | Unset
        The same as the parameter.
    result_ttl : float | None | Unset
        The same as the parameter.
    parent : Router | None
        Router this one is included into.
    routers : list[Router]
        Routers included into this one.
    """

    # True only for App: it ends the chain of routers and cannot be included.
    is_root: bool = False

    def __init__(
        self,
        prefix: str = "",
        *,
        lifespan: Lifespan | None = None,
        middlewares: Sequence[Middleware] = (),
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
    ) -> None:
        super().__init__()
        self.prefix: str = _check_name("prefix", prefix) if prefix else ""
        self.lifespan: Lifespan | None = lifespan
        self.middlewares: tuple[Middleware, ...] = tuple(middlewares)
        self.retry: Retry | Unset = retry
        self.timeout: float | Unset | None = timeout
        self.result_ttl: float | Unset | None = _check_ttl(result_ttl)
        self.parent: Router | None = None
        self.routers: list[Router] = []
        self._queues: dict[str, Queue] = {}

    def queue(
        self,
        name: str,
        *,
        concurrency: int = DEFAULT_CONCURRENCY,
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
        middlewares: Sequence[Middleware] = (),
    ) -> Queue:
        """Declare a queue.

        Parameters
        ----------
        name : str
            Name inside the router.
        concurrency : int
            How many of its tasks one worker process runs at once.
        retry : Retry | Unset
            Default retry policy of its tasks.
        timeout : float | None | Unset
            Default time limit of its tasks.
        result_ttl : float | None | Unset
            Seconds to keep the result when the task runs as a subtask, None for no limit,
            inherited when unset.
        middlewares : Sequence[Middleware]
            Middleware of its tasks.

        Returns
        -------
        Queue
            The queue, ready to register tasks.

        Raises
        ------
        ConfigError
            If this router has a queue with this name already.
        """
        if name in self._queues:
            raise ConfigError(f"queue {name!r} is already defined in this router")
        queue = Queue(
            self,
            name,
            concurrency=concurrency,
            retry=retry,
            timeout=timeout,
            result_ttl=result_ttl,
            middlewares=middlewares,
        )
        self._queues[name] = queue
        return queue

    @property
    def default(self) -> Queue:
        """The queue behind ``@router.task``, created on first use."""
        return self._queues.get("default") or self.queue("default")

    @overload
    def task[S, **P, T](
        self, fn: Callable[Concatenate[Context[S], P], T], /
    ) -> Task[Concatenate[Context[S], P], P, T]: ...
    @overload
    def task[**P, T](self, fn: Callable[P, T], /) -> Task[P, P, T]: ...
    @overload
    def task(
        self,
        /,
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
        middlewares: Sequence[Middleware] = (),
    ) -> TaskDecorator: ...

    def task(
        self,
        fn: Callable[..., object] | None = None,
        /,
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | None | Unset = UNSET,  # noqa: RUF036
        result_ttl: float | None | Unset = UNSET,  # noqa: RUF036
        middlewares: Sequence[Middleware] = (),
    ) -> object:
        """Register a function in the ``default`` queue of this router. See :meth:`Queue.task`.

        Parameters
        ----------
        fn : Callable[..., object] | None
            The function, when used without settings.
        name : str | None
            Name inside the router. None takes it from the function.
        retry : Retry | Unset
            Retry policy, inherited when unset.
        timeout : float | None | Unset
            Seconds one attempt may take, None for no limit, inherited when unset.
        result_ttl : float | None | Unset
            Seconds to keep the result when the task runs as a subtask, None for no limit,
            inherited when unset.
        middlewares : Sequence[Middleware]
            Middleware of this task only.

        Returns
        -------
        object
            The task, or a decorator that creates it. See the overloads for exact types.
        """
        decorator = self.default.task(
            name=name, retry=retry, timeout=timeout, result_ttl=result_ttl, middlewares=middlewares
        )
        return decorator if fn is None else decorator(fn)

    def include_router(self, router: "Router") -> None:
        """Attach another router below this one.

        Parameters
        ----------
        router : Router
            Router that has no parent yet. Its tasks can be enqueued once the chain ends in an App.

        Raises
        ------
        ConfigError
            If it is an App, is included already, or contains this router.
        """
        if router.is_root:
            raise ConfigError("an App cannot be included into another router")
        if router.parent is not None:
            raise ConfigError(f"router {router.prefix!r} is already included")
        if router in self.lineage():
            raise ConfigError("a router cannot include itself")
        router.parent = self
        self.routers.append(router)

    def lineage(self) -> Iterator["Router"]:
        """Go up to the root.

        Yields
        ------
        Router
            This router first, the outermost one last.
        """
        node: Router | None = self
        while node is not None:
            yield node
            node = node.parent

    def walk(self) -> Iterator["Router"]:
        """Go down through everything that is included.

        Yields
        ------
        Router
            This router first, then the ones below, depth first.
        """
        yield self
        for router in self.routers:
            yield from router.walk()

    def qualify(self, name: str) -> str:
        """Add the prefixes of this router and its parents to a name.

        Parameters
        ----------
        name : str
            Name inside this router.

        Returns
        -------
        str
            For example ``billing.eu.charge``.
        """
        prefixes = [router.prefix for router in self.lineage() if router.prefix]
        return ".".join([*reversed(prefixes), name])

    @property
    def own_queues(self) -> list[Queue]:
        """Queues of this router, without the ones below."""
        return list(self._queues.values())

    @property
    def app(self) -> "App":
        """The App at the top. Raises NotBoundError when there is none yet."""
        root = list(self.lineage())[-1]
        if not root.is_root:
            raise NotBoundError(
                f"router {root.prefix!r} is not included into an App; "
                + "call app.include_router(...) and import the module that does it"
            )
        return cast("App", root)  # `is_root` is True only there; importing App would be a cycle
