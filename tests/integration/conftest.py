from collections.abc import Generator

import pytest
from redis_server import RedisServer


@pytest.fixture(scope="session")
def redis_server(tmp_path_factory: pytest.TempPathFactory) -> Generator[RedisServer, None, None]:
    server = RedisServer(tmp_path_factory.mktemp("redis"))
    yield server
    server.stop()
