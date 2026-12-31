from __future__ import annotations


class KyuuError(Exception):
    """Base class for every error raised by kyuu itself."""


class ConfigError(KyuuError):
    """The application is wired incorrectly."""


class NotBoundError(ConfigError):
    """A task was used before its router was included into an App."""


class SerializationError(KyuuError):
    """Task arguments cannot be represented as JSON."""


class RetryLater(KyuuError):
    """Raise inside a task to run it again after `delay` seconds.

    Counts as an attempt, so the retry policy still limits it.
    """

    def __init__(self, delay: float = 0) -> None:
        super().__init__(f"retry requested in {delay}s")
        self.delay = delay


class Reject(KyuuError):
    """Raise inside a task to send it to the dead letter queue without more retries."""
