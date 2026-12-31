"""End-to-end cases for a worker. A subclass provides the fixtures of `BackendContract`."""

import asyncio
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, override

import pytest

from contracts.backend import LEASE, Advance
from kyuu import App, Backend, CallNext, Context, Message, Middleware, Reject, Retry, RetryLater, Router

FAST = Retry(max_attempts=3, delay=0)


class WorkerContract:
    """Needs the fixtures `backend` and `advance`."""

    @pytest.fixture
    def app(self, backend: Backend) -> App:
        return App(backend)

    async def test_async_and_sync_tasks(self, app: App) -> None:
        seen: list[Any] = []

        @app.task
        async def a(x: int, *, y: int = 0) -> None:
            seen.append((x, y))

        @app.task
        def b(ctx: Context[None], x: int) -> None:
            seen.append((ctx.task, x, threading.current_thread() is threading.main_thread()))

        job = await a.enqueue(1, y=2)
        assert (job.task, job.queue) == ("a", "default")
        _ = await asyncio.to_thread(b.enqueue_sync, 3)
        await app.run_worker(burst=True)
        assert sorted(seen, key=str) == [("b", 3, False), (1, 2)]

    async def test_retry_then_dead_then_requeue(self, app: App) -> None:
        attempts: list[int] = []
        broken = True

        @app.task(retry=FAST)
        async def flaky(ctx: Context[None]) -> None:
            attempts.append(ctx.attempt)
            if broken:
                raise ValueError("boom")

        _ = await flaky.enqueue()
        await app.run_worker(burst=True)
        assert attempts == [1, 2, 3]
        [letter] = await app.backend.dead_letters("default")
        assert "ValueError: boom" in letter.error

        broken = False
        assert await app.requeue_dead("default") == 1
        await app.run_worker(burst=True)
        assert attempts == [1, 2, 3, 1]
        assert (await app.backend.stats("default")).dead == 0

    async def test_reject_and_retry_later(self, app: App) -> None:
        runs: list[str] = []

        @app.task(retry=FAST)
        async def reject() -> None:
            runs.append("reject")
            raise Reject("bad input")

        @app.task(retry=FAST)
        async def later(ctx: Context[None]) -> None:
            runs.append("later")
            if ctx.attempt == 1:
                raise RetryLater(0)

        _ = await reject.enqueue()
        _ = await later.enqueue()
        await app.run_worker(burst=True)
        assert sorted(runs) == ["later", "later", "reject"]
        [letter] = await app.backend.dead_letters("default")
        assert letter.error == "rejected: bad input"

    async def test_only_selected_queues_run(self, app: App) -> None:
        seen: list[str] = []
        one, two = app.queue("one"), app.queue("two")

        @one.task
        async def first() -> None:
            seen.append("first")

        @two.task
        async def second() -> None:
            seen.append("second")

        _ = await first.enqueue()
        _ = await second.enqueue()
        _ = await first.options(queue=two).enqueue()
        await app.run_worker(["two"], burst=True)
        assert sorted(seen) == ["first", "second"]
        assert (await app.backend.stats("one")).ready == 1

    async def test_lifespans(self, app: App) -> None:
        events: list[str] = []

        def span(name: str) -> Any:
            @asynccontextmanager
            async def lifespan() -> AsyncGenerator[str, None]:
                events.append(f"+{name}")
                yield name
                events.append(f"-{name}")

            return lifespan

        app.lifespan = span("app")
        billing = Router("billing", lifespan=span("billing"))
        emails = Router("emails", lifespan=span("emails"))
        nested = Router("eu")

        @nested.task
        async def charge(ctx: Context[str]) -> None:
            events.append(f"{ctx.task}:{ctx.state}:{ctx.app_state}")

        @emails.task
        async def send() -> None: ...

        billing.include_router(nested)
        app.include_router(billing)
        app.include_router(emails)
        _ = await charge.enqueue()
        await app.run_worker(["billing.eu.default"], burst=True)
        assert events == ["+app", "+billing", "billing.eu.charge:billing:app", "-billing", "-app"]

    async def test_middleware_order_headers_and_every_attempt(self, app: App) -> None:
        log: list[str] = []

        class Tag(Middleware):
            def __init__(self, name: str) -> None:
                super().__init__()
                self.name = name

            @override
            def on_enqueue(self, message: Message) -> None:
                message.headers[self.name] = "1"

            @override
            async def on_execute(self, ctx: Context[Any], call_next: CallNext) -> Any:
                log.append(f">{self.name}")
                try:
                    return await call_next(ctx)
                finally:
                    log.append(f"<{self.name}")

        app.middlewares = (Tag("app"),)
        q = app.queue("q", middlewares=[Tag("queue")])

        @q.task(middlewares=[Tag("task")], retry=FAST)
        async def job(ctx: Context[None]) -> None:
            log.append(",".join(ctx.headers))
            if ctx.attempt == 1:
                raise ValueError

        _ = await job.options(headers={"x": "y"}).enqueue()
        await app.run_worker(burst=True)
        once = [">app", ">queue", ">task", "x,app,queue,task", "<task", "<queue", "<app"]
        assert log == once * 2

    async def test_garbage_and_unknown_tasks_are_buried(self, app: App) -> None:
        _ = app.queue("q", retry=Retry(max_attempts=2, delay=0))
        await app.backend.enqueue("q", "not json")
        await app.backend.enqueue("q", Message(task="nope", queue="q").dumps())
        await app.run_worker(burst=True)
        errors = sorted(d.error for d in await app.backend.dead_letters("q"))
        assert "malformed message" in "".join(errors)
        assert "unknown task 'nope'" in "".join(errors)

    async def test_startup_error_propagates(self, app: App) -> None:
        @asynccontextmanager
        async def broken() -> AsyncGenerator[None, None]:
            raise RuntimeError("no database")
            yield  # pyright: ignore[reportUnreachable] - makes this function a generator

        app.lifespan = broken
        _ = app.queue("q")
        with pytest.raises(RuntimeError, match="no database"):
            await app.run_worker(burst=True)

    async def test_attempt_that_takes_too_long_fails(self, app: App) -> None:
        @app.task(timeout=0, retry=Retry(max_attempts=1))
        async def slow() -> None:
            _ = await asyncio.Event().wait()

        _ = await slow.enqueue()
        await app.run_worker(burst=True)
        [letter] = await app.backend.dead_letters("default")
        assert "TimeoutError" in letter.error

    async def test_queues_have_separate_limits(self, app: App) -> None:
        peak = {"slow": 0, "fast": 0}
        now = {"slow": 0, "fast": 0}
        both_full = asyncio.Event()

        async def work(ctx: Context[None]) -> None:
            now[ctx.queue] += 1
            peak[ctx.queue] = max(peak[ctx.queue], now[ctx.queue])
            if now == {"slow": 1, "fast": 4}:
                both_full.set()
            _ = await both_full.wait()
            await asyncio.sleep(0)
            now[ctx.queue] -= 1

        slow = app.queue("slow", concurrency=1).task(name="s")(work)
        fast = app.queue("fast", concurrency=4).task(name="f")(work)
        for _ in range(8):
            _ = await slow.enqueue()
            _ = await fast.enqueue()
        await asyncio.wait_for(app.run_worker(burst=True), 20)
        assert peak == {"slow": 1, "fast": 4}

    async def test_shutdown_returns_unfinished_work_without_spending_an_attempt(self, app: App) -> None:
        started, stop = asyncio.Event(), asyncio.Event()
        attempts: list[int] = []

        @app.task
        async def long(ctx: Context[None]) -> None:
            attempts.append(ctx.attempt)
            started.set()
            if len(attempts) == 1:
                _ = await asyncio.Event().wait()

        _ = await long.enqueue()
        worker = asyncio.create_task(app.run_worker(stop=stop, grace=0))
        _ = await started.wait()
        stop.set()
        await asyncio.wait_for(worker, 20)
        assert (await app.backend.stats("default")).ready == 1
        await app.run_worker(burst=True)
        assert attempts == [1, 1]

    async def test_shutdown_waits_for_running_tasks(self, app: App) -> None:
        started, stop, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

        @app.task
        async def short() -> None:
            started.set()
            _ = await release.wait()

        _ = await short.enqueue()
        worker = asyncio.create_task(app.run_worker(stop=stop))
        _ = await started.wait()
        stop.set()
        release.set()
        await asyncio.wait_for(worker, 20)
        s = await app.backend.stats("default")
        assert (s.ready, s.running, s.dead) == (0, 0, 0)

    async def test_task_that_kills_workers_ends_up_dead(self, app: App, advance: Advance) -> None:
        @app.task(retry=Retry(max_attempts=2))
        async def killer() -> None:
            raise AssertionError("must not run again")

        _ = await killer.enqueue()
        for consumer in "ab":  # two workers took it and disappeared
            assert await app.backend.fetch("default", consumer, limit=1, wait=0, lease=LEASE)
            await advance(LEASE * 1.2)
        await app.run_worker(burst=True, lease=LEASE)
        [letter] = await app.backend.dead_letters("default")
        assert "worker was lost" in letter.error

    async def test_burst_does_not_wait_for_delayed_tasks(self, app: App, advance: Advance) -> None:
        runs: list[int] = []

        @app.task
        async def later(n: int) -> None:
            runs.append(n)

        _ = await later.options(delay=0.5).enqueue(1)
        await app.run_worker(burst=True)
        assert runs == []
        await advance(0.6)
        await app.run_worker(burst=True)
        assert runs == [1]
