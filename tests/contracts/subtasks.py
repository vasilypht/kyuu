"""End-to-end cases for subtasks. A subclass provides the fixtures of `BackendContract`."""

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date

import pytest

from contracts.backend import LEASE, Advance
from kyuu import App, Backend, ChildFailed, Context, Message, Reject, ResultExpired, Retry

ONCE = Retry(max_attempts=1)


async def until(check: Callable[[], Awaitable[bool]]) -> None:
    async with asyncio.timeout(20):
        while not await check():  # noqa: ASYNC110 - the state is in the backend, not in an event
            await asyncio.sleep(0.001)


@dataclass
class Report:
    day: date
    total: int


class SubtasksContract:
    """Needs the fixtures `backend` and `advance`."""

    @pytest.fixture
    def app(self, backend: Backend) -> App:
        return App(backend, retry=Retry(max_attempts=2, delay=0))

    async def run(self, app: App) -> None:
        await asyncio.wait_for(app.run_worker(burst=True), 20)

    async def test_parent_awaits_typed_results(self, app: App) -> None:
        got: list[object] = []

        @app.task
        async def build(day: date) -> Report:
            return Report(day, 7)

        @app.task
        def double(n: int) -> int:
            return n * 2

        @app.task
        async def parent(ctx: Context[None]) -> None:
            report = await ctx.spawn(build, date(2026, 1, 2))
            got.append(await report.result())
            async with ctx.group() as group:
                numbers = [group.spawn(double, n) for n in range(50)]
            got.append([number.value for number in numbers])

        _ = await parent.enqueue()
        await self.run(app)
        assert got == [Report(date(2026, 1, 2), 7), [n * 2 for n in range(50)]]

    async def test_waiting_parents_do_not_block_their_queue(self, app: App) -> None:
        queue = app.queue("q", concurrency=1)
        done: list[int] = []
        now = peak = 0

        @queue.task(retry=ONCE)
        async def nested(ctx: Context[None], depth: int) -> int:
            nonlocal now, peak
            now += 1
            peak = max(peak, now)
            await asyncio.sleep(0)
            now -= 1
            if depth == 0:
                return 0
            child = await ctx.spawn(nested, depth - 1)
            result = await child.result() + 1
            now += 1
            peak = max(peak, now)
            await asyncio.sleep(0)
            now -= 1
            if ctx.parent is None:
                done.append(result)
            return result

        for _ in range(3):
            _ = await nested.enqueue(3)
        await self.run(app)
        assert done == [3, 3, 3]
        assert peak == 1

    async def test_repeated_parent_does_not_repeat_finished_children(self, app: App) -> None:
        runs: Counter[str] = Counter()

        @app.task
        async def child(name: str) -> str:
            runs[name] += 1
            return name

        @app.task
        async def parent(ctx: Context[None]) -> None:
            names = ["a", "b", "same", "same"]
            if ctx.attempt == 2:
                names.reverse()  # results must not depend on the order of calls
            async with ctx.group() as group:
                children = [group.spawn(child, name) for name in names]
            assert [c.value for c in children] == names
            if ctx.attempt == 1:
                raise ValueError("after the children")

        _ = await parent.enqueue()
        await self.run(app)
        assert runs == {"a": 1, "b": 1, "same": 2}
        assert await app.backend.dead_letters("default") == []

    async def test_failed_child_fails_the_parent_and_starts_anew_with_it(self, app: App) -> None:
        runs: list[int] = []

        @app.task
        async def child(ctx: Context[None]) -> str:
            runs.append(ctx.attempt)
            if len(runs) < 3:
                raise ValueError("boom")
            return "ok"

        errors: list[ChildFailed] = []
        results: list[str] = []

        @app.task
        async def parent(ctx: Context[None]) -> None:
            try:
                results.append(await (await ctx.spawn(child)).result())
            except ChildFailed as exc:
                errors.append(exc)
                raise

        _ = await parent.enqueue()
        await self.run(app)
        assert runs == [1, 2, 1]
        assert results == ["ok"]
        [error] = errors
        assert str(error).endswith("ValueError: boom")
        assert "Traceback" in error.error

    async def test_group_reports_all_failures_after_the_rest_has_finished(self, app: App) -> None:
        finished: list[int] = []
        caught: list[str] = []

        @app.task
        async def child(n: int) -> int:
            if n % 2:
                raise Reject(f"odd {n}")
            finished.append(n)
            return n

        @app.task
        async def parent(ctx: Context[None]) -> None:
            children = []
            try:
                async with ctx.group() as group:
                    children = [group.spawn(child, n) for n in range(4)]
            except* ChildFailed as failed:
                caught.extend(str(exc).split(": ")[-1] for exc in failed.exceptions)
            assert children[2].value == 2

        _ = await parent.enqueue()
        await self.run(app)
        assert sorted(finished) == [0, 2]
        assert caught == ["odd 1", "odd 3"]

    async def test_key_identifies_a_child_instead_of_its_arguments(self, app: App) -> None:
        seen: list[int] = []

        @app.task
        async def child(n: int) -> int:
            seen.append(n)
            return n

        @app.task
        async def parent(ctx: Context[None]) -> None:
            first = await ctx.options(key="a.b/c").spawn(child, ctx.attempt)
            assert await first.result() == 1
            with pytest.raises(ValueError, match="already used"):
                _ = await ctx.options(key="a.b/c").spawn(child, 5)
            if ctx.attempt == 1:
                raise ValueError("again")

        _ = await parent.enqueue()
        await self.run(app)
        assert seen == [1]
        assert await app.backend.dead_letters("default") == []

    async def test_sync_task_creates_children(self, app: App) -> None:
        parents: list[str | None] = []

        @app.task
        async def child(ctx: Context[None], n: int) -> None:
            parents.append(ctx.parent)

        @app.task
        def parent(ctx: Context[None]) -> None:
            _ = ctx.spawn_sync(child, 1)
            if ctx.attempt == 1:
                raise ValueError("again")

        job = await parent.enqueue()
        await self.run(app)
        assert parents == [job.id]

    async def test_ordinary_enqueue_only_remembers_the_parent(self, app: App) -> None:
        parents: list[str | None] = []

        @app.task
        async def child(ctx: Context[None]) -> object:
            parents.append(ctx.parent)
            return object()  # not serializable, and nobody needs it

        @app.task
        async def parent() -> None:
            _ = await child.enqueue()
            _ = await asyncio.to_thread(child.enqueue_sync)

        job = await parent.enqueue()
        await self.run(app)
        assert parents == [job.id, job.id]

    async def test_result_that_cannot_be_sent_fails_the_child(self, app: App) -> None:
        @app.task
        async def child() -> object:
            return date(2026, 1, 1)  # the annotation does not say how to restore it

        @app.task(retry=ONCE)
        async def parent(ctx: Context[None]) -> None:
            with pytest.raises(ChildFailed, match="result"):
                _ = await (await ctx.spawn(child)).result()

        _ = await parent.enqueue()
        await self.run(app)
        [letter] = await app.backend.dead_letters("default")
        assert Message.loads(letter.payload).task == "child"

    async def test_result_ttl(self, app: App, advance: Advance) -> None:
        errors: list[Exception] = []

        @app.task(result_ttl=0.5)
        async def short() -> int:
            return 1

        @app.task
        async def child(n: int) -> int:
            return n

        @app.task(retry=ONCE)
        async def parent(ctx: Context[None]) -> None:
            by_task = await ctx.spawn(short)
            by_call = await ctx.options(result_ttl=0.5).spawn(child, 1)
            kept = await ctx.spawn(child, 2)

            async def children_finished() -> bool:
                stats = await app.backend.stats("default")
                return stats.ready == 0 and stats.running == 1

            await until(children_finished)
            await advance(0.6)
            for subtask in (by_task, by_call, kept):
                try:
                    _ = await subtask.result()
                except ResultExpired as exc:
                    errors.append(exc)

        _ = await parent.enqueue()
        await self.run(app)
        assert len(errors) == 2
        assert await app.backend.dead_letters("default") == []

    async def test_timeout_stands_still_while_waiting(self, app: App) -> None:
        # The child takes longer than the parent is allowed to work.
        finished: list[bool] = []

        @app.task
        async def child() -> None:
            await asyncio.sleep(0.4)

        @app.task(timeout=0.2, retry=ONCE)
        async def parent(ctx: Context[None]) -> None:
            _ = await (await ctx.spawn(child)).result()
            finished.append(True)
            await asyncio.sleep(10)

        _ = await parent.enqueue()
        await self.run(app)
        assert finished == [True]
        [letter] = await app.backend.dead_letters("default")
        assert "TimeoutError" in letter.error

    async def test_shutdown_returns_a_waiting_parent_at_once(self, app: App) -> None:
        other = app.queue("other")
        attempts: list[int] = []
        results: list[int] = []
        spawned, stop = asyncio.Event(), asyncio.Event()

        @other.task
        async def child() -> int:
            return 5

        @app.task
        async def parent(ctx: Context[None]) -> None:
            attempts.append(ctx.attempt)
            subtask = await ctx.spawn(child)
            spawned.set()
            results.append(await subtask.result())

        _ = await parent.enqueue()
        worker = asyncio.create_task(app.run_worker(["default"], stop=stop, grace=60))
        _ = await spawned.wait()
        stop.set()
        await asyncio.wait_for(worker, 10)
        assert (await app.backend.stats("other")).ready == 1
        await self.run(app)
        assert attempts == [1, 1]
        assert results == [5]

    async def test_child_that_killed_its_workers_fails_the_parent(self, app: App, advance: Advance) -> None:
        other = app.queue("other")
        failed: list[str] = []

        @other.task(retry=ONCE)
        async def killer() -> None:
            raise AssertionError("must not run again")

        @app.task(retry=ONCE)
        async def parent(ctx: Context[None]) -> None:
            subtask = await ctx.spawn(killer)
            try:
                _ = await subtask.result()
            except ChildFailed as exc:
                failed.append(str(exc))

        _ = await parent.enqueue()
        stop = asyncio.Event()
        worker = asyncio.create_task(app.run_worker(["default"], stop=stop))

        async def child_is_ready() -> bool:
            return (await app.backend.stats("other")).ready == 1

        async def parent_is_done() -> bool:
            return bool(failed)

        await until(child_is_ready)
        assert await app.backend.fetch("other", "lost", limit=1, wait=0, lease=LEASE)
        await advance(LEASE * 1.2)
        await app.run_worker(["other"], burst=True, lease=LEASE)
        await until(parent_is_done)
        stop.set()
        await worker
        assert "worker was lost" in failed[0]

    async def test_requeued_child_is_not_started_twice(self, app: App) -> None:
        fixed = False
        runs = 0

        @app.task(retry=ONCE)
        async def child() -> int:
            nonlocal runs
            if not fixed:
                raise ValueError("bug")
            runs += 1
            return 3

        results: list[int] = []

        @app.task(retry=ONCE)
        async def parent(ctx: Context[None]) -> None:
            results.append(await (await ctx.spawn(child)).result())

        _ = await parent.enqueue()
        await self.run(app)
        fixed = True
        assert await app.requeue_dead("default") == 2
        await self.run(app)
        assert (runs, results) == (1, [3])
