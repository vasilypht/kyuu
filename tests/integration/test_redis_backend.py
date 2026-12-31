import asyncio
import uuid
from collections.abc import AsyncGenerator

import pytest
from contracts.backend import Advance, BackendContract
from contracts.worker import WorkerContract
from redis_server import RedisServer

from kyuu import App
from kyuu.backends.redis import RedisBackend

pytestmark = pytest.mark.integration


@pytest.fixture
async def backend(redis_server: RedisServer) -> AsyncGenerator[RedisBackend, None]:
    backend = RedisBackend(redis_server.url, prefix=f"t{uuid.uuid4().hex}")
    yield backend
    await backend.close()


@pytest.fixture
def advance() -> Advance:
    # Leases are measured by the clock of Redis, which a test cannot move.
    return asyncio.sleep


class TestRedisBackend(BackendContract):
    async def test_queue_survives_a_flush(self, backend: RedisBackend, redis_server: RedisServer) -> None:
        assert await backend.fetch("q", "a", limit=1, wait=0, lease=60) == []
        redis_server.delete_keys()
        await backend.enqueue("q", "x")
        assert len(await backend.fetch("q", "a", limit=1, wait=0, lease=60)) == 1


class TestWorkerOnRedis(WorkerContract):
    async def test_heartbeat_prevents_a_second_run(self, app: App) -> None:
        runs = 0

        @app.task
        async def long() -> None:
            nonlocal runs
            runs += 1
            await asyncio.sleep(1.5)

        _ = await long.enqueue()
        _ = await asyncio.gather(*(app.run_worker(burst=True, lease=0.6) for _ in range(2)))
        assert runs == 1

    async def test_heartbeat_goes_on_during_shutdown(self, app: App) -> None:
        started, stop = asyncio.Event(), asyncio.Event()
        runs = 0

        @app.task
        async def long() -> None:
            nonlocal runs
            runs += 1
            started.set()
            await asyncio.sleep(1.5)

        _ = await long.enqueue()
        worker = asyncio.create_task(app.run_worker(stop=stop, lease=0.6))
        _ = await started.wait()
        stop.set()
        await app.run_worker(burst=True, lease=0.6)
        await worker
        assert runs == 1

    async def test_worker_leaves_shared_connections_open(self, app: App) -> None:
        _ = app.queue("q")
        other = asyncio.create_task(app.backend.fetch("other", "someone", limit=1, wait=1, lease=30))
        await asyncio.sleep(0.05)
        await app.run_worker(burst=True)
        assert await other == []

    async def test_running_worker_picks_up_a_delayed_task(self, app: App) -> None:
        done, stop = asyncio.Event(), asyncio.Event()

        @app.task
        async def later() -> None:
            done.set()

        worker = asyncio.create_task(app.run_worker(stop=stop))
        start = asyncio.get_running_loop().time()
        _ = await later.options(delay=0.5).enqueue()
        _ = await asyncio.wait_for(done.wait(), 10)
        assert asyncio.get_running_loop().time() - start >= 0.45
        stop.set()
        await worker
