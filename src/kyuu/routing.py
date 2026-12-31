from __future__ import annotations

import functools
import inspect
import re
import typing
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Concatenate, Final, Generic, ParamSpec, TypeVar, overload

from .codec import Codec
from .context import Context
from .errors import ConfigError, NotBoundError, SerializationError
from .message import Message
from .middleware import Middleware
from .retry import Retry

if TYPE_CHECKING:
    from .app import App

C = ParamSpec("C")  # parameters of the function itself
P = ParamSpec("P")  # parameters of `enqueue`: the same, without the context
T = TypeVar("T")
S = TypeVar("S")

Lifespan = Callable[[], AbstractAsyncContextManager[Any]]


class Unset:
    """Distinguishes "not configured here" from an explicit None."""

    def __repr__(self) -> str:
        return "UNSET"


UNSET: Final = Unset()

DEFAULT_RETRY = Retry()
DEFAULT_TIMEOUT = 600.0
DEFAULT_CONCURRENCY = 10

_NAME = re.compile(r"[A-Za-z0-9_\-]+(\.[A-Za-z0-9_\-]+)*")


def _check_name(kind: str, name: str) -> str:
    if not _NAME.fullmatch(name):
        raise ConfigError(
            f"invalid {kind} {name!r}: use letters, digits, '_' and '-', separated by dots"
        )
    return name


def _takes_context(fn: Callable[..., Any]) -> bool:
    first = next(iter(inspect.signature(fn).parameters.values()), None)
    if first is None:
        return False
    try:
        annotation = typing.get_type_hints(fn).get(first.name)
    except Exception:  # names under TYPE_CHECKING or defined later: fall back to the source text
        annotation = first.annotation
    if isinstance(annotation, str):
        return re.match(r"([\w.]+\.)?Context(\[|$)", annotation) is not None
    return annotation is Context or typing.get_origin(annotation) is Context


@dataclass(frozen=True, slots=True)
class Job:
    """A handle to an enqueued task."""

    id: str
    task: str
    queue: str


class Task(Generic[C, P, T]):
    """Calling it runs the function right here; `enqueue` sends it to a worker."""

    def __init__(
        self,
        fn: Callable[C, T],
        queue: Queue,
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | Unset | None = UNSET,
        middlewares: Sequence[Middleware] = (),
    ) -> None:
        self.fn = fn
        self.home = queue
        self.local_name = _check_name("task name", name or fn.__name__)
        self.takes_context = _takes_context(fn)
        self.is_async = inspect.iscoroutinefunction(fn)
        self._retry = retry
        self._timeout = timeout
        self.middlewares = tuple(middlewares)
        signature = inspect.signature(fn)
        if self.takes_context:
            signature = signature.replace(parameters=list(signature.parameters.values())[1:])
        self._signature = signature
        self.codec = Codec(fn, signature)
        functools.update_wrapper(self, fn)

    def __call__(self, *args: C.args, **kwargs: C.kwargs) -> T:
        return self.fn(*args, **kwargs)

    def __repr__(self) -> str:
        return f"<Task {self.name}>"

    @property
    def name(self) -> str:
        return self.home.router.qualify(self.local_name)

    @property
    def retry(self) -> Retry:
        for value in (self._retry, self.home.retry, *(r.retry for r in self.home.router.lineage())):
            if not isinstance(value, Unset):
                return value
        return DEFAULT_RETRY

    @property
    def timeout(self) -> float | None:
        for value in (
            self._timeout,
            self.home.timeout,
            *(r.timeout for r in self.home.router.lineage()),
        ):
            if not isinstance(value, Unset):
                return value
        return DEFAULT_TIMEOUT

    def middleware_chain(self) -> list[Middleware]:
        outer = [m for r in reversed(list(self.home.router.lineage())) for m in r.middlewares]
        return [*outer, *self.home.middlewares, *self.middlewares]

    def options(
        self,
        *,
        delay: float = 0,
        queue: Queue | None = None,
        headers: dict[str, str] | None = None,
    ) -> Call[P]:
        """Settings for one call: `task.options(delay=60).enqueue(...)`."""
        return Call(self, delay=delay, queue=queue, headers=headers)

    async def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        return await Call[P](self).enqueue(*args, **kwargs)

    def enqueue_sync(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        """The same for code without an event loop: Django, Flask, scripts, sync tasks."""
        return Call[P](self).enqueue_sync(*args, **kwargs)

    def dump_arguments(
        self, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> tuple[list[Any], dict[str, Any]]:
        """Fail on wrong arguments here and not later in a worker."""
        try:
            self._signature.bind(*args, **kwargs)
        except TypeError as exc:
            raise TypeError(f"{self.local_name}: {exc}") from None
        try:
            return self.codec.dump(args, kwargs)
        except SerializationError as exc:
            raise SerializationError(f"{self.local_name}: {exc}") from exc.__cause__


class Call(Generic[P]):
    def __init__(
        self,
        task: Task[Any, P, Any],
        *,
        delay: float = 0,
        queue: Queue | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self._task = task
        self._delay = delay
        self._queue = queue or task.home
        self._headers = headers or {}

    def _prepare(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> tuple[App, Message, str]:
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
        )
        for middleware in self._task.middleware_chain():
            middleware.on_enqueue(message)
        return app, message, message.dumps()

    async def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        app, message, payload = self._prepare(args, kwargs)
        await app.backend.enqueue(message.queue, payload, self._delay)
        return Job(message.id, message.task, message.queue)

    def enqueue_sync(self, *args: P.args, **kwargs: P.kwargs) -> Job:
        app, message, payload = self._prepare(args, kwargs)
        app.backend.enqueue_sync(message.queue, payload, self._delay)
        return Job(message.id, message.task, message.queue)


class TaskDecorator(typing.Protocol):
    @overload
    def __call__(
        self, fn: Callable[Concatenate[Context[S], P], T], /
    ) -> Task[Concatenate[Context[S], P], P, T]: ...
    @overload
    def __call__(self, fn: Callable[P, T], /) -> Task[P, P, T]: ...


class Queue:
    """A named queue with its own concurrency, retries and timeout."""

    def __init__(
        self,
        router: Router,
        name: str,
        *,
        concurrency: int = DEFAULT_CONCURRENCY,
        retry: Retry | Unset = UNSET,
        timeout: float | Unset | None = UNSET,
        middlewares: Sequence[Middleware] = (),
    ) -> None:
        if concurrency < 1:
            raise ConfigError("concurrency must be at least 1")
        self.router = router
        self.local_name = _check_name("queue name", name)
        self.concurrency = concurrency
        self.retry = retry
        self.timeout = timeout
        self.middlewares = tuple(middlewares)
        self.tasks: list[Task[Any, Any, Any]] = []

    def __repr__(self) -> str:
        return f"<Queue {self.name}>"

    @property
    def name(self) -> str:
        return self.router.qualify(self.local_name)

    @overload
    def task(
        self, fn: Callable[Concatenate[Context[S], P], T], /
    ) -> Task[Concatenate[Context[S], P], P, T]: ...
    @overload
    def task(self, fn: Callable[P, T], /) -> Task[P, P, T]: ...
    @overload
    def task(
        self,
        /,
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | Unset | None = UNSET,
        middlewares: Sequence[Middleware] = (),
    ) -> TaskDecorator: ...

    def task(self, fn: Callable[..., Any] | None = None, /, **options: Any) -> Any:
        """Register a function: `@queue.task` or `@queue.task(timeout=60)`."""

        def register(fn: Callable[..., Any]) -> Task[Any, Any, Any]:
            task: Task[Any, Any, Any] = Task(fn, self, **options)
            self.tasks.append(task)
            return task

        return register if fn is None else register(fn)


class Router:
    """A group of queues and tasks that knows nothing about the App it will be part of."""

    def __init__(
        self,
        prefix: str = "",
        *,
        lifespan: Lifespan | None = None,
        middlewares: Sequence[Middleware] = (),
        retry: Retry | Unset = UNSET,
        timeout: float | Unset | None = UNSET,
    ) -> None:
        self.prefix = _check_name("prefix", prefix) if prefix else ""
        self.lifespan = lifespan
        self.middlewares = tuple(middlewares)
        self.retry = retry
        self.timeout = timeout
        self.parent: Router | None = None
        self.routers: list[Router] = []
        self._queues: dict[str, Queue] = {}

    def queue(
        self,
        name: str,
        *,
        concurrency: int = DEFAULT_CONCURRENCY,
        retry: Retry | Unset = UNSET,
        timeout: float | Unset | None = UNSET,
        middlewares: Sequence[Middleware] = (),
    ) -> Queue:
        if name in self._queues:
            raise ConfigError(f"queue {name!r} is already defined in this router")
        queue = Queue(
            self,
            name,
            concurrency=concurrency,
            retry=retry,
            timeout=timeout,
            middlewares=middlewares,
        )
        self._queues[name] = queue
        return queue

    @property
    def default(self) -> Queue:
        """The queue behind `@router.task`, created on first use."""
        return self._queues.get("default") or self.queue("default")

    @overload
    def task(
        self, fn: Callable[Concatenate[Context[S], P], T], /
    ) -> Task[Concatenate[Context[S], P], P, T]: ...
    @overload
    def task(self, fn: Callable[P, T], /) -> Task[P, P, T]: ...
    @overload
    def task(
        self,
        /,
        *,
        name: str | None = None,
        retry: Retry | Unset = UNSET,
        timeout: float | Unset | None = UNSET,
        middlewares: Sequence[Middleware] = (),
    ) -> TaskDecorator: ...

    def task(self, fn: Callable[..., Any] | None = None, /, **options: Any) -> Any:
        """Register a function in the `default` queue of this router."""
        return self.default.task(**options) if fn is None else self.default.task(fn)

    def include_router(self, router: Router) -> None:
        if router.parent is not None:
            raise ConfigError(f"router {router.prefix!r} is already included")
        if router in self.lineage():
            raise ConfigError("a router cannot include itself")
        if router._is_root:
            raise ConfigError("an App cannot be included into another router")
        router.parent = self
        self.routers.append(router)

    _is_root = False

    def lineage(self) -> Iterator[Router]:
        """This router and everything above it, innermost first."""
        node: Router | None = self
        while node is not None:
            yield node
            node = node.parent

    def walk(self) -> Iterator[Router]:
        yield self
        for router in self.routers:
            yield from router.walk()

    def qualify(self, name: str) -> str:
        prefixes = [r.prefix for r in self.lineage() if r.prefix]
        return ".".join([*reversed(prefixes), name])

    @property
    def own_queues(self) -> list[Queue]:
        return list(self._queues.values())

    @property
    def app(self) -> App:
        root = list(self.lineage())[-1]
        if not root._is_root:
            raise NotBoundError(
                f"router {root.prefix!r} is not included into an App; "
                "call app.include_router(...) and import the module that does it"
            )
        return typing.cast("App", root)


__all__ = ["Call", "Job", "Queue", "Router", "Task"]
