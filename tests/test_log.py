from __future__ import annotations

import asyncio
import io
import json
import logging
from collections.abc import Iterator
from typing import Any

import pytest
import structlog

from kyuu import App, Context, Retry, configure_logging


@pytest.fixture(autouse=True)
def restore_root() -> Iterator[None]:
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


async def run(app: App, *tasks: Any) -> None:
    for task in tasks:
        await task.enqueue()
    await app.run_worker(burst=True)


async def test_json() -> None:
    app, out = App("memory://"), io.StringIO()
    configure_logging("json", stream=out)

    @app.task
    async def one(ctx: Context[None]) -> None:
        ctx.log.info("привет %s", "мир", name="n", level="mine", amount=5)
        await asyncio.sleep(0.01)
        logging.getLogger("lib").warning("from %s", "library", extra={"size": 3})

    @app.task
    def two() -> None:
        logging.getLogger("lib").warning("from thread")

    @app.task(retry=Retry(max_attempts=1))
    async def bad() -> None:
        raise ValueError("boom")

    await run(app, one, two, bad)
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    by_event = {line["event"]: line for line in lines}

    hello = by_event["привет мир"]
    assert (hello["name"], hello["amount"], hello["level"]) == ("n", 5, "info")
    assert (hello["task"], hello["queue"], hello["attempt"]) == ("one", "default", 1)
    assert hello["logger"] == "kyuu.task.one"
    assert hello["timestamp"].endswith("Z")
    assert len(hello["task_id"]) == 32
    assert by_event["from library"]["task_id"] == hello["task_id"]
    assert by_event["from library"]["size"] == 3
    assert by_event["from thread"]["task"] == "two"
    failed = by_event["task failed, no attempts left"]
    assert failed["level"] == "error"
    assert "ValueError: boom" in failed["exception"]
    assert "task_id" not in by_event["worker stopped"]
    assert not any("kyuu_event" in line for line in lines)


async def test_console() -> None:
    app, out = App("memory://"), io.StringIO()
    configure_logging("console", stream=out)

    @app.task(retry=Retry(max_attempts=1))
    async def bad(ctx: Context[None]) -> None:
        secret = "hunter2"
        ctx.log.info("hello", amount=5)
        raise ValueError(len(secret))

    await run(app, bad)
    text = out.getvalue()
    assert "amount=5" in text
    assert "ValueError: 7" in text
    assert "hunter2" not in text.replace('secret = "hunter2"', "")
    assert "\x1b[" not in text


async def test_embedded_worker_changes_no_settings(caplog: pytest.LogCaptureFixture) -> None:
    app = App("memory://")
    before = (list(logging.getLogger().handlers), structlog.get_config())

    @app.task
    async def f(ctx: Context[None]) -> None:
        ctx.log.info("100% ready", name="x")

    with caplog.at_level("INFO"):
        await run(app, f)
    assert any(m.startswith("100% ready") and "name='x'" in m for m in caplog.messages)
    assert (list(logging.getLogger().handlers), structlog.get_config()) == before
