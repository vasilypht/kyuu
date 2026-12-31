from __future__ import annotations

import shutil
import socket
import subprocess
import time
import uuid
from collections.abc import AsyncIterator, Iterator

import pytest

from kyuu import App, Backend, MemoryBackend
from kyuu.backends.redis import RedisBackend


class RedisServer:
    """A throwaway Redis that tests may restart. Persists every write."""

    def __init__(self, directory: str) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.directory = directory
        self.url = f"redis://127.0.0.1:{self.port}/0"
        self.start()

    def start(self) -> None:
        self.process = subprocess.Popen(
            f"redis-server --port {self.port} --bind 127.0.0.1 --appendonly yes".split(),
            cwd=self.directory,
            stdout=subprocess.DEVNULL,
        )
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", self.port), 0.1).close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("redis-server did not start")

    def stop(self) -> None:
        self.process.terminate()
        self.process.wait()


@pytest.fixture(scope="session")
def redis_server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[RedisServer]:
    if shutil.which("redis-server") is None:
        pytest.skip("redis-server is not installed")
    server = RedisServer(str(tmp_path_factory.mktemp("redis")))
    yield server
    server.stop()


@pytest.fixture(params=["memory", "redis"])
def make_backend(request: pytest.FixtureRequest) -> Backend:
    if request.param == "memory":
        return MemoryBackend()
    server = request.getfixturevalue("redis_server")
    return RedisBackend(server.url, prefix=f"t{uuid.uuid4().hex}")


@pytest.fixture
async def backend(make_backend: Backend) -> AsyncIterator[Backend]:
    yield make_backend
    await make_backend.close()


@pytest.fixture
def app(backend: Backend) -> App:
    return App(backend)
