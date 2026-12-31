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
from kyuu.log import get_logger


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


def test_result_ttl_comes_from_the_nearest_level() -> None:
    app = App("memory://", result_ttl=100)
    router = Router("r", result_ttl=None)
    queue = router.queue("q", result_ttl=5)
    app.include_router(router)

    def f() -> None: ...

    assert app.task(f).result_ttl == 100
    assert router.task(f).result_ttl is None
    assert queue.task(name="a")(f).result_ttl == 5
    assert queue.task(name="b", result_ttl=1)(f).result_ttl == 1
    assert App("memory://").task(f).result_ttl == 24 * 60 * 60
    with pytest.raises(ConfigError, match="result_ttl must be positive"):
        _ = queue.task(name="c", result_ttl=0)(f)


def test_subtasks_outside_a_worker_explain_themselves() -> None:
    ctx = Context[None](
        id="1",
        task="t",
        queue="q",
        attempt=1,
        max_attempts=1,
        enqueued_at=0,
        args=[],
        kwargs={},
        headers={},
        state=None,
        app_state=None,
        log=get_logger("test"),
    )
    with pytest.raises(RuntimeError, match="need a worker"):
        _ = ctx.group()
