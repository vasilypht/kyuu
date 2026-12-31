"""A throwaway Redis for integration tests."""

import shutil
import socket
import subprocess
import time
from pathlib import Path

import pytest
import redis


class RedisServer:
    """Starts ``redis-server`` on a free port. Persists its data, so it can be restarted."""

    def __init__(self, directory: Path) -> None:
        super().__init__()
        if shutil.which("redis-server") is None:
            pytest.fail("integration tests need redis-server 6.2+ in PATH: apt install redis-server", pytrace=False)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port: int = probe.getsockname()[1]
        self.directory: Path = directory
        self.url: str = f"redis://127.0.0.1:{self.port}/0"
        self.start()

    def start(self) -> None:
        self.process: subprocess.Popen[bytes] = subprocess.Popen(
            f"redis-server --port {self.port} --bind 127.0.0.1 --appendonly yes".split(),
            cwd=self.directory,
            stdout=subprocess.DEVNULL,
        )
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", self.port), 0.1).close()
                return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"redis-server did not start on port {self.port}")

    def stop(self) -> None:
        self.process.terminate()
        _ = self.process.wait()

    def delete_keys(self) -> None:
        """Flush everything. Tests of one pytest worker run one by one, so nobody else is hurt."""
        with redis.Redis(port=self.port) as client:
            _ = client.flushall()
