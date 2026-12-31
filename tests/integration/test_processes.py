"""Real processes, real signals, a real Redis."""

import asyncio
import os
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Generator
from pathlib import Path

import pytest
from redis_server import RedisServer

from kyuu import App
from kyuu.backends.redis import RedisBackend

pytestmark = pytest.mark.integration

APP = """
import asyncio, os, time
from kyuu import App, Context
from kyuu.backends.redis import RedisBackend

app = App(RedisBackend(os.environ["URL"], prefix=os.environ["PREFIX"]))

def note(line):
    with open(os.environ["LOG"], "a") as f:
        f.write(line + "\\n")

@app.task
async def job(ctx: Context[None], n: int, seconds: float):
    note(f"start {n} {ctx.attempt} {os.getpid()}")
    await asyncio.sleep(seconds)
    note(f"done {n}")

@app.task
async def parent(ctx: Context[None]):
    note(f"parent {ctx.attempt}")
    async with ctx.group() as group:
        for n, seconds in ((1, 0), (2, 1.5)):
            group.spawn(job, n, seconds)
    note("finished")
"""


class Env:
    def __init__(self, path: Path, url: str) -> None:
        super().__init__()
        self.path, self.log = path, path / "log"
        self.log.touch()
        _ = (path / "crashapp.py").write_text(APP)
        self.prefix = uuid.uuid4().hex
        self.env = {
            **os.environ,
            "URL": url,
            "PREFIX": self.prefix,
            "LOG": str(self.log),
        }
        self.app = App(RedisBackend(url, prefix=self.prefix))
        self.job = self.app.task(name="job")(_job)
        self.parent = self.app.task(name="parent")(_parent)
        self.processes: list[subprocess.Popen[bytes]] = []

    def worker(self, *extra: str) -> subprocess.Popen[bytes]:
        command = [sys.executable, "-m", "kyuu", "run", "crashapp:app", "--lease", "1", *extra]
        process = subprocess.Popen(command, cwd=self.path, env=self.env)
        self.processes.append(process)
        return process

    def lines(self, prefix: str) -> list[str]:
        return [x for x in self.log.read_text().splitlines() if x.startswith(prefix)]

    def wait(self, check: Callable[[], bool], timeout: float = 20) -> None:
        deadline = time.monotonic() + timeout
        while not check():
            assert time.monotonic() < deadline, self.log.read_text()
            time.sleep(0.05)


def _job(n: int, seconds: float) -> None: ...


def _parent() -> None: ...


@pytest.fixture
def env(tmp_path: Path, redis_server: RedisServer) -> Generator[Env, None, None]:
    env = Env(tmp_path, redis_server.url)
    yield env
    for process in env.processes:
        if process.poll() is None:
            process.kill()
        _ = process.wait()


def test_sigkill_in_the_middle_of_a_task(env: Env) -> None:
    victim = env.worker()
    for n in range(5):
        _ = env.job.enqueue_sync(n, 1.0)
    env.wait(lambda: len(env.lines("start")) == 5)
    victim.send_signal(signal.SIGKILL)
    _ = victim.wait()
    assert env.lines("done") == []

    _ = env.worker()
    env.wait(lambda: len(env.lines("done")) == 5)
    assert sorted(env.lines("done")) == [f"done {n}" for n in range(5)]
    assert {line.split()[2] for line in env.lines("start")[5:]} == {"2"}


def test_sigkill_of_a_parent_that_waits(env: Env) -> None:
    victim = env.worker()
    _ = env.parent.enqueue_sync()
    env.wait(lambda: len(env.lines("done 1")) == 1 and len(env.lines("start 2")) == 1)
    time.sleep(0.2)  # let the result of the first child reach Redis
    victim.send_signal(signal.SIGKILL)
    _ = victim.wait()

    _ = env.worker()
    env.wait(lambda: len(env.lines("finished")) == 1)
    assert env.lines("parent") == ["parent 1", "parent 2"]
    assert len(env.lines("start 1")) == 1  # finished before the crash, so not repeated
    assert [line.split()[2] for line in env.lines("start 2")] == ["1", "2"]


def test_sigterm_finishes_running_tasks(env: Env) -> None:
    worker = env.worker()
    _ = env.job.enqueue_sync(1, 0.7)
    env.wait(lambda: len(env.lines("start")) == 1)
    worker.send_signal(signal.SIGTERM)
    assert worker.wait(10) == 0
    assert env.lines("done") == ["done 1"]


def test_supervisor_replaces_a_dead_child(env: Env) -> None:
    parent = env.worker("--workers", "2")
    _ = env.job.enqueue_sync(1, 0)
    env.wait(lambda: len(env.lines("done")) == 1)
    time.sleep(5.5)  # after that a crash is not treated as a configuration error
    _ = env.job.enqueue_sync(2, 1.0)
    env.wait(lambda: len(env.lines("start 2")) == 1)
    os.kill(int(env.lines("start 2")[0].split()[3]), signal.SIGKILL)
    env.wait(lambda: len(env.lines("done 2")) == 1)
    assert parent.poll() is None
    parent.send_signal(signal.SIGTERM)
    assert parent.wait(10) == 0


def test_redis_restart(env: Env, redis_server: RedisServer) -> None:
    _ = env.worker()
    _ = env.job.enqueue_sync(1, 1.0)
    env.wait(lambda: len(env.lines("start")) == 1)
    redis_server.stop()
    time.sleep(1.5)
    redis_server.start()
    env.wait(lambda: len(env.lines("done 1")) >= 1)
    _ = env.job.enqueue_sync(2, 0)
    env.wait(lambda: len(env.lines("done 2")) >= 1)


def test_enqueue_from_several_event_loops(env: Env) -> None:
    async def send(n: int) -> None:
        _ = await env.job.enqueue(n, 0)
        await env.app.close()

    for n in range(3):
        asyncio.run(send(n))
    _ = env.worker("--burst").wait(20)
    assert len(env.lines("done")) == 3


def test_cli_errors(env: Env) -> None:
    assert env.worker("--queues", "nope").wait(10) == 1
