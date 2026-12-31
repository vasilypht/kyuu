import pytest

import kyuu
from kyuu import (
    App,
    ConfigError,
    Context,
    MemoryBackend,
    NotBoundError,
    Retry,
    Router,
    SerializationError,
)


def test_direct_call_runs_the_function() -> None:
    app = App("memory://")

    @app.task
    def add(a: int, b: int) -> int:
        """Docs."""
        return a + b

    assert add(1, 2) == 3
    assert add.__doc__ == "Docs."


def test_context_detection() -> None:
    app = App("memory://")

    @app.task
    async def a(ctx: Context[int], x: int) -> None: ...

    @app.task
    async def b(ctx: "kyuu.Context[NotImported]", x: int) -> None: ...  # type: ignore  # noqa: F821

    @app.task
    async def c(ctx: int) -> None: ...

    assert [t.takes_context for t in (a, b, c)] == [True, True, False]


def test_unbound_router() -> None:
    router = Router("billing")

    @router.task
    def f() -> None: ...

    with pytest.raises(NotBoundError, match="billing"):
        _ = f.enqueue_sync()


def test_arguments_are_checked_before_sending() -> None:
    app = App("memory://")

    @app.task
    def f(ctx: Context[None], x: object) -> None: ...

    with pytest.raises(TypeError, match="missing a required argument"):
        f.enqueue_sync()  # type: ignore[call-arg]
    with pytest.raises(SerializationError, match="f: argument 'x': object is not"):
        _ = f.enqueue_sync(object())


def test_wiring_errors() -> None:
    app = App("memory://")
    _ = app.queue("q")
    with pytest.raises(ConfigError, match="already defined"):
        _ = app.queue("q")
    with pytest.raises(ConfigError, match="invalid"):
        _ = app.queue("a b")
    router = Router("r")
    app.include_router(router)
    with pytest.raises(ConfigError, match="already included"):
        App("memory://").include_router(router)
    with pytest.raises(ConfigError, match="App cannot"):
        app.include_router(App("memory://"))
    with pytest.raises(ConfigError, match="scheme"):
        _ = App("kafka://x")

    def same() -> None: ...

    _ = app.task(same)
    _ = app.task(same)
    with pytest.raises(ConfigError, match="two tasks"):
        _ = app.all_tasks()


def test_settings_are_inherited() -> None:
    app = App("memory://", retry=Retry(max_attempts=9), timeout=1)
    router = Router("r", timeout=None)
    app.include_router(router)
    q = router.queue("q", retry=Retry(max_attempts=5))

    @q.task
    def a() -> None: ...

    @q.task(timeout=7, retry=Retry(max_attempts=2))
    def b() -> None: ...

    assert (a.name, a.retry.max_attempts, a.timeout) == ("r.a", 5, None)
    assert (b.retry.max_attempts, b.timeout) == (2, 7)


async def test_test_mode() -> None:
    app = App("redis://nowhere.invalid")
    seen = []

    @app.task
    async def f(x: int) -> None:
        seen.append(x)

    with app.test_mode() as memory:
        assert isinstance(memory, MemoryBackend)
        _ = await f.enqueue(1)
        await app.run_worker(burst=True)
    assert seen == [1]
    assert app.backend is not memory


def test_backoff() -> None:
    retry = Retry(delay=1, factor=2, max_delay=5, jitter=False)
    assert [retry.delay_after(n) for n in (1, 2, 3, 4, 10_000)] == [1, 2, 4, 5, 5]
