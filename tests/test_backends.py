"""The contract every backend has to satisfy."""

from __future__ import annotations

import asyncio
import time

from kyuu import Backend
from kyuu.backends import Delivery


async def fetch(
    b: Backend, consumer: str = "a", *, limit: int = 10, wait: float = 0.05, lease: float = 30
) -> list[Delivery]:
    return await b.fetch("q", consumer, limit=limit, wait=wait, lease=lease)


async def test_fifo_limit_and_ack(backend: Backend) -> None:
    for p in "123":
        await backend.enqueue("q", p)
    first = await fetch(backend, limit=2)
    assert [d.payload for d in first] == ["1", "2"]
    assert [d.payload for d in await fetch(backend, "b")] == ["3"]
    for d in first:
        await backend.ack(d)
    s = await backend.stats("q")
    assert (s.ready, s.delayed, s.running, s.dead) == (0, 0, 1, 0)


async def test_delayed(backend: Backend) -> None:
    await backend.enqueue("q", "later", delay=0.3)
    assert await fetch(backend) == []
    assert (await backend.stats("q")).delayed == 1
    await asyncio.sleep(0.35)
    assert [d.payload for d in await fetch(backend)] == ["later"]


async def test_fetch_wakes_up_for_new_work(backend: Backend) -> None:
    waiting = asyncio.create_task(fetch(backend, wait=5))
    await asyncio.sleep(0.1)
    start = time.monotonic()
    await backend.enqueue("q", "x")
    assert len(await waiting) == 1
    assert time.monotonic() - start < 1


async def test_expired_lease_moves_and_fences_the_old_owner(backend: Backend) -> None:
    await backend.enqueue("q", "x")
    [old] = await fetch(backend, "a", lease=0.1)
    assert await fetch(backend, "b", lease=0.1) == []
    await asyncio.sleep(0.15)
    [new] = await fetch(backend, "b", lease=0.1)
    assert (new.payload, new.deliveries) == ("x", 2)
    assert await backend.retry(old, "x", 0) is False
    assert await backend.bury(old, "x", "e") is False
    assert await backend.retry(new, "y", 0) is True
    [again] = await fetch(backend)
    assert (again.payload, again.deliveries) == ("y", 1)


async def test_extend_keeps_the_lease(backend: Backend) -> None:
    await backend.enqueue("q", "x")
    [mine] = await fetch(backend, "a", lease=0.4)
    for _ in range(4):
        await asyncio.sleep(0.2)
        await backend.extend([mine])
        assert await fetch(backend, "b", lease=0.4) == []


async def test_late_extend_does_not_steal_back(backend: Backend) -> None:
    await backend.enqueue("q", "x")
    [old] = await fetch(backend, "a", lease=0.1)
    await asyncio.sleep(0.15)
    [new] = await fetch(backend, "b", lease=0.1)
    await backend.extend([old])
    assert await backend.retry(new, "x", 0) is True


async def test_bury_and_revive(backend: Backend) -> None:
    await backend.enqueue("q", "x")
    [d] = await fetch(backend)
    assert await backend.bury(d, "x", "boom")
    [letter] = await backend.dead_letters("q")
    assert (letter.payload, letter.error) == ("x", "boom")
    assert abs(letter.failed_at - time.time()) < 5
    assert await backend.revive("q", letter.id, "x2")
    assert not await backend.revive("q", letter.id, "x2")
    assert [d.payload for d in await fetch(backend)] == ["x2"]
    assert (await backend.stats("q")).dead == 0


async def test_forget_consumer_keeps_unfinished_work(backend: Backend) -> None:
    await backend.enqueue("q", "x")
    await fetch(backend, "a", lease=0.1)
    await backend.forget_consumer("q", "a")
    await asyncio.sleep(0.15)
    assert [d.payload for d in await fetch(backend, "b", lease=0.1)] == ["x"]


async def test_concurrent_consumers_never_share(backend: Backend) -> None:
    await asyncio.gather(*(backend.enqueue("q", str(i)) for i in range(200)))

    async def drain(name: str) -> list[str]:
        got: list[str] = []
        while batch := await fetch(backend, name, limit=7):
            got += [d.payload for d in batch]
        return got

    parts = await asyncio.gather(*(drain(f"c{i}") for i in range(5)))
    assert sorted(int(p) for part in parts for p in part) == list(range(200))
