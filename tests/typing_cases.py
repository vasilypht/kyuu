"""Checked by mypy and pyright, never executed. Unused ignores are errors in mypy."""

from dataclasses import dataclass
from typing import assert_type

from kyuu import App, Context, Job, Router, Subtask


@dataclass
class State:
    dsn: str


app = App("memory://")
router = Router("billing")
queue = router.queue("invoices")


@app.task
async def plain(url: str, times: int = 1) -> int:
    return times


@queue.task
async def with_ctx(ctx: Context[State], user_id: int) -> str:
    return ctx.state.dsn


@queue.task(timeout=5)
def sync_ctx(ctx: Context[State], user_id: int) -> str:
    return ctx.state.dsn


@queue.task(result_ttl=60)
async def parent(ctx: Context[None]) -> None:
    # Assigned first: inside assert_type(await ...) mypy infers Any for generic coroutines.
    a = await ctx.spawn(plain, "x", times=2)
    b = await ctx.spawn(with_ctx, 1)
    c = await ctx.spawn(sync_ctx, 1)
    d = await ctx.options(key="a", result_ttl=5).spawn(plain, "x")
    async with ctx.group() as group:
        e = group.spawn(plain, "x")
        f = group.options(key="b").spawn(sync_ctx, user_id=1)
    _ = assert_type(a, Subtask[int])
    _ = assert_type(await b.result(), str)
    _ = assert_type(c, Subtask[str])
    _ = assert_type(d, Subtask[int])
    _ = assert_type(e.value, int)
    _ = assert_type(f.value, str)
    _ = assert_type(ctx.spawn_sync(sync_ctx, 1), str)

    await ctx.spawn(plain, 1)  # type: ignore[call-overload]
    group.spawn(with_ctx, "1")  # type: ignore[call-overload]
    ctx.spawn_sync(sync_ctx, "1")  # type: ignore[arg-type]


async def check(ctx: Context[State]) -> None:
    _ = assert_type(await plain.enqueue("x", times=2), Job)
    _ = assert_type(await plain("x"), int)
    _ = assert_type(await with_ctx(ctx, 1), str)
    _ = assert_type(sync_ctx(ctx, 1), str)
    _ = await with_ctx.enqueue(1)
    _ = await with_ctx.options(delay=5).enqueue(user_id=1)
    _ = sync_ctx.enqueue_sync(1)

    await plain.enqueue(1)  # type: ignore[arg-type]
    await with_ctx.enqueue("1")  # type: ignore[arg-type]
    await with_ctx.options(delay=5).enqueue("1")  # type: ignore[arg-type]
    sync_ctx.enqueue_sync()  # type: ignore[call-arg]
