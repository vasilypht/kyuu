"""Storages for queues. Modules that need an extra package are imported on demand."""

from ..errors import ConfigError
from .base import Backend, DeadLetter, Delivery, Outcome, Record, Stats
from .memory import MemoryBackend

__all__ = ["Backend", "DeadLetter", "Delivery", "MemoryBackend", "Outcome", "Record", "Stats", "from_url"]


def from_url(url: str) -> Backend:
    """Create a backend from its address. Does not connect.

    Parameters
    ----------
    url : str
        ``redis://``, ``rediss://`` or ``unix://`` as redis-py understands them, or ``memory://``.

    Returns
    -------
    Backend
        The backend with default settings.

    Raises
    ------
    ConfigError
        If the scheme is unknown or the package it needs is not installed.
    """
    scheme = url.partition("://")[0]
    if scheme == "memory":
        return MemoryBackend()
    if scheme in ("redis", "rediss", "unix"):
        from .redis import RedisBackend

        return RedisBackend(url)
    raise ConfigError(f"unknown backend URL scheme {scheme!r}; supported: redis, rediss, unix, memory")
