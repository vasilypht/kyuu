"""Checked by mypy and pyright, never executed. Unused ignores are errors in mypy."""

from dataclasses import dataclass
from typing import assert_type

from kyuu import App, Context, Job, Router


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


async def check(ctx: Context[State]) -> None:
    assert_type(await plain.enqueue("x", times=2), Job)
    assert_type(await plain("x"), int)
    assert_type(await with_ctx(ctx, 1), str)
    assert_type(sync_ctx(ctx, 1), str)
    await with_ctx.enqueue(1)
    await with_ctx.options(delay=5).enqueue(user_id=1)
    sync_ctx.enqueue_sync(1)

    await plain.enqueue(1)  # type: ignore[arg-type]
    await with_ctx.enqueue("1")  # type: ignore[arg-type]
    await with_ctx.options(delay=5).enqueue("1")  # type: ignore[arg-type]
    sync_ctx.enqueue_sync()  # type: ignore[call-arg]
