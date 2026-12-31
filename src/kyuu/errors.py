"""Exceptions that kyuu raises, and the ones a task raises to control its own fate."""


class KyuuError(Exception):
    """Base class for every error raised by kyuu itself."""


class ConfigError(KyuuError):
    """The application is wired incorrectly: names, queues, routers, or a missing extra."""


class NotBoundError(ConfigError):
    """A task was used before its router was included into an App."""


class SerializationError(KyuuError):
    """Task arguments cannot travel as JSON, or a message cannot be read back."""


class RetryLater(KyuuError):
    """Raise inside a task to run it again later.

    Counts as an attempt, so the retry policy still limits it.

    Parameters
    ----------
    delay : float
        Seconds before the next attempt. Replaces the delay of the retry policy.

    Attributes
    ----------
    delay : float
        The same value.
    """

    def __init__(self, delay: float = 0) -> None:
        super().__init__(f"retry requested in {delay}s")
        self.delay: float = delay


class Reject(KyuuError):
    """Raise inside a task to send it to the dead letters without more attempts."""


class ChildFailed(KyuuError):
    """A subtask ran out of attempts or was rejected.

    Parameters
    ----------
    id : str
        Id of the subtask.
    task : str
        Its full name.
    error : str
        Why it failed, usually a traceback.

    Attributes
    ----------
    id : str
        Id of the subtask.
    task : str
        Its full name.
    error : str
        The same text as in its dead letter.
    """

    def __init__(self, id: str, task: str, error: str) -> None:
        lines = error.strip().splitlines()
        super().__init__(f"subtask {task} ({id}) failed: {lines[-1] if lines else 'unknown error'}")
        self.id: str = id
        self.task: str = task
        self.error: str = error


class ResultExpired(KyuuError):
    """The result of a subtask is not stored any more.

    Parameters
    ----------
    id : str
        Id of the subtask.
    task : str
        Its full name.
    """

    def __init__(self, id: str, task: str) -> None:
        super().__init__(f"the result of subtask {task} ({id}) is gone; increase result_ttl to keep it longer")
