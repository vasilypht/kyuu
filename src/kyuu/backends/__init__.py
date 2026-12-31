from __future__ import annotations

from ..errors import ConfigError
from .base import Backend, DeadLetter, Delivery, Stats
from .memory import MemoryBackend

__all__ = ["Backend", "DeadLetter", "Delivery", "MemoryBackend", "Stats", "from_url"]


def from_url(url: str) -> Backend:
    scheme = url.partition("://")[0]
    if scheme == "memory":
        return MemoryBackend()
    if scheme in ("redis", "rediss", "unix"):
        from .redis import RedisBackend

        return RedisBackend(url)
    raise ConfigError(f"unknown backend URL scheme {scheme!r}; supported: redis, rediss, memory")
