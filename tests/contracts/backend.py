"""Cases that every backend has to pass. A subclass provides the fixtures."""

import asyncio
import time
from collections.abc import Awaitable, Callable

from kyuu import Backend
from kyuu.backends import Delivery, Outcome, Record

type Advance = Callable[[float], Awaitable[None]]

LEASE = 0.6


async def fetch(
    b: Backend, consumer: str = "a", *, limit: int = 10, wait: float = 0, lease: float = LEASE
) -> list[Delivery]:
    return await b.fetch("q", consumer, limit=limit, wait=wait, lease=lease)


class BackendContract:
    """Needs the fixtures `backend` and `advance`, which moves the time of the backend."""

    async def test_payloads_come_in_order_up_to_the_limit(self, backend: Backend) -> None:
        for p in "123":
            await backend.enqueue("q", p)
        first = await fetch(backend, limit=2)
        assert [d.payload for d in first] == ["1", "2"]
        assert [d.payload for d in await fetch(backend, "b")] == ["3"]
        for d in first:
            await backend.ack(d)
        s = await backend.stats("q")
        assert (s.ready, s.delayed, s.running, s.dead) == (0, 0, 1, 0)

    async def test_sync_enqueue_reaches_the_same_queue(self, backend: Backend) -> None:
        await asyncio.to_thread(backend.enqueue_sync, "q", "x")
        assert [d.payload for d in await fetch(backend)] == ["x"]

    async def test_stats_of_an_unused_queue_are_zero(self, backend: Backend) -> None:
        s = await backend.stats("unused")
        assert (s.ready, s.delayed, s.running, s.dead) == (0, 0, 0, 0)

    async def test_delayed_payload_appears_when_its_time_comes(self, backend: Backend, advance: Advance) -> None:
        await backend.enqueue("q", "later", delay=0.5)
        assert await fetch(backend) == []
        assert (await backend.stats("q")).delayed == 1
        await advance(0.6)
        assert [d.payload for d in await fetch(backend)] == ["later"]

    async def test_waiting_fetch_wakes_up_for_new_work(self, backend: Backend) -> None:
        waiting = asyncio.create_task(fetch(backend, wait=30))
        await asyncio.sleep(0)
        await backend.enqueue("q", "x")
        assert len(await asyncio.wait_for(waiting, 5)) == 1

    async def test_expired_lease_moves_and_fences_the_old_owner(self, backend: Backend, advance: Advance) -> None:
        await backend.enqueue("q", "x")
        [old] = await fetch(backend, "a")
        assert await fetch(backend, "b") == []
        await advance(LEASE * 1.2)
        [new] = await fetch(backend, "b")
        assert (new.payload, new.deliveries) == ("x", 2)
        assert await backend.retry(old, "x", 0) is False
        assert await backend.bury(old, "x", "e") is False
        assert await backend.retry(new, "y", 0) is True
        [again] = await fetch(backend)
        assert (again.payload, again.deliveries) == ("y", 1)

    async def test_extend_keeps_the_lease(self, backend: Backend, advance: Advance) -> None:
        await backend.enqueue("q", "x")
        [mine] = await fetch(backend, "a")
        for _ in range(3):
            await advance(LEASE / 2)
            await backend.extend([mine])
            assert await fetch(backend, "b") == []

    async def test_late_extend_does_not_steal_the_lease_back(self, backend: Backend, advance: Advance) -> None:
        await backend.enqueue("q", "x")
        [old] = await fetch(backend, "a")
        await advance(LEASE * 1.2)
        [new] = await fetch(backend, "b")
        await backend.extend([old])
        assert await backend.retry(new, "x", 0) is True

    async def test_dead_letter_can_be_revived_once(self, backend: Backend) -> None:
        await backend.enqueue("q", "x")
        [d] = await fetch(backend)
        assert await backend.bury(d, "x", "boom")
        [letter] = await backend.dead_letters("q")
        assert (letter.payload, letter.error) == ("x", "boom")
        assert abs(letter.failed_at - time.time()) < 60
        assert await backend.revive("q", letter.id, "x2")
        assert not await backend.revive("q", letter.id, "x2")
        assert [d.payload for d in await fetch(backend)] == ["x2"]
        assert (await backend.stats("q")).dead == 0

    async def test_forgetting_a_consumer_keeps_its_unfinished_work(self, backend: Backend, advance: Advance) -> None:
        await backend.enqueue("q", "x")
        _ = await fetch(backend, "a")
        await backend.forget_consumer("q", "a")
        await advance(LEASE * 1.2)
        assert [d.payload for d in await fetch(backend, "b")] == ["x"]

    async def test_concurrent_consumers_never_share_a_payload(self, backend: Backend) -> None:
        _ = await asyncio.gather(*(backend.enqueue("q", str(i)) for i in range(200)))

        async def drain(name: str) -> list[str]:
            got: list[str] = []
            while batch := await fetch(backend, name, limit=7, lease=60):
                got += [d.payload for d in batch]
            return got

        parts = await asyncio.gather(*(drain(f"c{i}") for i in range(5)))
        assert sorted(int(p) for part in parts for p in part) == list(range(200))

    async def test_record_follows_a_spawned_payload(self, backend: Backend, advance: Advance) -> None:
        assert await backend.records("q", []) == []
        assert await backend.records("q", ["r"]) == [None]
        assert await backend.spawn("q", "x", "r")
        assert not await backend.spawn("q", "x", "r")
        [d] = await fetch(backend)
        assert not await backend.spawn("q", "x", "r")
        assert await backend.bury(d, "x", "boom", Outcome("r", "boom", None))
        assert await backend.records("q", ["r", "none"]) == [Record("failed", "boom"), None]
        [letter] = await backend.dead_letters("q")
        assert await backend.revive("q", letter.id, "x", "r")
        assert await backend.records("q", ["r"]) == [Record("pending", "")]
        [d] = await fetch(backend)
        await backend.ack(d, Outcome("r", "", 0.5))
        assert await backend.records("q", ["r"]) == [Record("succeeded", "")]
        assert not await backend.spawn("q", "x", "r")
        await advance(0.6)
        assert await backend.records("q", ["r"]) == [None]
        assert await backend.spawn("q", "x", "r")

    async def test_spawn_after_a_failure_starts_again(self, backend: Backend) -> None:
        assert await backend.spawn("q", "x", "r")
        [d] = await fetch(backend)
        assert await backend.bury(d, "x", "boom", Outcome("r", "boom", 60))
        assert await backend.spawn("q", "y", "r", delay=60)
        assert await backend.records("q", ["r"]) == [Record("pending", "")]
        assert (await backend.stats("q")).delayed == 1
