from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from kyuu import App, CallNext, Context, Message, Middleware, Reject, Retry, RetryLater, Router

FAST = Retry(max_attempts=3, delay=0)


async def test_async_and_sync_tasks(app: App) -> None:
    seen: list[Any] = []

    @app.task
    async def a(x: int, *, y: int = 0) -> None:
        seen.append((x, y))

    @app.task
    def b(ctx: Context[None], x: int) -> None:
        seen.append((ctx.task, x, threading.current_thread() is threading.main_thread()))

    job = await a.enqueue(1, y=2)
    assert (job.task, job.queue) == ("a", "default")
    await asyncio.to_thread(b.enqueue_sync, 3)
    await app.run_worker(burst=True)
    assert sorted(seen, key=str) == [("b", 3, False), (1, 2)]


async def test_retry_then_dead_then_requeue(app: App) -> None:
    attempts: list[int] = []
    broken = True

    @app.task(retry=FAST)
    async def flaky(ctx: Context[None]) -> None:
        attempts.append(ctx.attempt)
        if broken:
            raise ValueError("boom")

    await flaky.enqueue()
    await app.run_worker(burst=True)
    assert attempts == [1, 2, 3]
    [letter] = await app.backend.dead_letters("default")
    assert "ValueError: boom" in letter.error

    broken = False
    assert await app.requeue_dead("default") == 1
    await app.run_worker(burst=True)
    assert attempts == [1, 2, 3, 1]
    assert (await app.backend.stats("default")).dead == 0


async def test_reject_and_retry_later(app: App) -> None:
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

    await reject.enqueue()
    await later.enqueue()
    await app.run_worker(burst=True)
    assert sorted(runs) == ["later", "later", "reject"]
    [letter] = await app.backend.dead_letters("default")
    assert letter.error == "rejected: bad input"


async def test_timeout(app: App) -> None:
    @app.task(timeout=0.05, retry=Retry(max_attempts=1))
    async def slow() -> None:
        await asyncio.sleep(10)

    await slow.enqueue()
    await app.run_worker(burst=True)
    [letter] = await app.backend.dead_letters("default")
    assert "TimeoutError" in letter.error


async def test_queues_have_separate_limits(app: App) -> None:
    peak = {"slow": 0, "fast": 0}
    now = {"slow": 0, "fast": 0}

    async def work(ctx: Context[None]) -> None:
        now[ctx.queue] += 1
        peak[ctx.queue] = max(peak[ctx.queue], now[ctx.queue])
        await asyncio.sleep(0.05)
        now[ctx.queue] -= 1

    slow = app.queue("slow", concurrency=1).task(name="s")(work)
    fast = app.queue("fast", concurrency=4).task(name="f")(work)
    for _ in range(8):
        await slow.enqueue()
        await fast.enqueue()
    await app.run_worker(burst=True)
    assert peak == {"slow": 1, "fast": 4}


async def test_only_selected_queues_run(app: App) -> None:
    seen: list[str] = []
    one, two = app.queue("one"), app.queue("two")

    @one.task
    async def first() -> None:
        seen.append("first")

    @two.task
    async def second() -> None:
        seen.append("second")

    await first.enqueue()
    await second.enqueue()
    await first.options(queue=two).enqueue()
    await app.run_worker(["two"], burst=True)
    assert sorted(seen) == ["first", "second"]
    assert (await app.backend.stats("one")).ready == 1


async def test_lifespans(app: App) -> None:
    events: list[str] = []

    def span(name: str) -> Any:
        @asynccontextmanager
        async def lifespan() -> AsyncIterator[str]:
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
    await charge.enqueue()
    await app.run_worker(["billing.eu.default"], burst=True)
    assert events == ["+app", "+billing", "billing.eu.charge:billing:app", "-billing", "-app"]


async def test_middleware_order_headers_and_every_attempt(app: App) -> None:
    log: list[str] = []

    class Tag(Middleware):
        def __init__(self, name: str) -> None:
            self.name = name

        def on_enqueue(self, message: Message) -> None:
            message.headers[self.name] = "1"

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

    await job.options(headers={"x": "y"}).enqueue()
    await app.run_worker(burst=True)
    once = [">app", ">queue", ">task", "x,app,queue,task", "<task", "<queue", "<app"]
    assert log == once * 2


async def test_shutdown_returns_unfinished_work_without_spending_an_attempt(app: App) -> None:
    started = asyncio.Event()
    attempts: list[int] = []

    @app.task
    async def long(ctx: Context[None]) -> None:
        attempts.append(ctx.attempt)
        started.set()
        if len(attempts) == 1:
            await asyncio.sleep(60)

    await long.enqueue()
    stop = asyncio.Event()
    worker = asyncio.create_task(app.run_worker(stop=stop, grace=0.1))
    await started.wait()
    stop.set()
    await asyncio.wait_for(worker, 5)
    assert (await app.backend.stats("default")).ready == 1
    await app.run_worker(burst=True)
    assert attempts == [1, 1]


async def test_shutdown_waits_for_running_tasks(app: App) -> None:
    started, done = asyncio.Event(), asyncio.Event()

    @app.task
    async def short() -> None:
        started.set()
        await asyncio.sleep(0.3)
        done.set()

    await short.enqueue()
    stop = asyncio.Event()
    # The lease is shorter than the task, so heartbeats have to continue while draining.
    worker = asyncio.create_task(app.run_worker(stop=stop, lease=0.15))
    await started.wait()
    stop.set()
    await worker
    assert done.is_set()
    s = await app.backend.stats("default")
    assert (s.ready, s.running) == (0, 0)


async def test_heartbeat_prevents_a_second_run(app: App) -> None:
    runs = 0

    @app.task
    async def long() -> None:
        nonlocal runs
        runs += 1
        await asyncio.sleep(1)

    await long.enqueue()
    await asyncio.gather(*(app.run_worker(burst=True, lease=0.3) for _ in range(2)))
    assert runs == 1


async def test_worker_leaves_shared_connections_open(app: App) -> None:
    app.queue("q")
    other = asyncio.create_task(app.backend.fetch("other", "someone", limit=1, wait=0.6, lease=30))
    await asyncio.sleep(0.05)
    await app.run_worker(burst=True)
    assert await other == []


async def test_task_that_kills_workers_ends_up_dead(app: App) -> None:
    @app.task(retry=Retry(max_attempts=2))
    async def killer() -> None:
        raise AssertionError("must not run again")

    await killer.enqueue()
    for consumer in "ab":  # two workers took it and disappeared
        await app.backend.fetch("default", consumer, limit=1, wait=0.05, lease=0.05)
        await asyncio.sleep(0.1)
    await app.run_worker(burst=True, lease=0.05)
    [letter] = await app.backend.dead_letters("default")
    assert "worker was lost" in letter.error


async def test_garbage_and_unknown_tasks_are_buried(app: App) -> None:
    app.queue("q", retry=Retry(max_attempts=2, delay=0))
    await app.backend.enqueue("q", "not json")
    await app.backend.enqueue("q", Message(task="nope", queue="q").dumps())
    await app.run_worker(burst=True)
    errors = sorted(d.error for d in await app.backend.dead_letters("q"))
    assert "malformed message" in "".join(errors)
    assert "unknown task 'nope'" in "".join(errors)


async def test_delayed_task_runs_in_time(app: App) -> None:
    done = asyncio.Event()

    @app.task
    async def later() -> None:
        done.set()

    stop = asyncio.Event()
    worker = asyncio.create_task(app.run_worker(stop=stop))
    start = time.monotonic()
    await later.options(delay=0.5).enqueue()
    await asyncio.wait_for(done.wait(), 5)
    assert 0.45 <= time.monotonic() - start < 2
    stop.set()
    await worker


async def test_startup_error_propagates(app: App) -> None:
    @asynccontextmanager
    async def broken() -> AsyncIterator[None]:
        raise RuntimeError("no database")
        yield

    app.lifespan = broken
    app.queue("q")
    with pytest.raises(RuntimeError, match="no database"):
        await app.run_worker(burst=True)
