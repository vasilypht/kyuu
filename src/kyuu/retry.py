"""Retry policy of a task."""

import random
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Retry:
    """Exponential backoff with a limited number of attempts.

    Attributes
    ----------
    max_attempts : int
        How many times the task may run in total, the first run included.
    delay : float
        Seconds to wait after the first failed attempt.
    factor : float
        Multiplier applied to the delay after every next failure.
    max_delay : float
        Upper limit of the delay, in seconds.
    jitter : bool
        Shorten every delay by a random share of up to a half, so that tasks which failed
        together do not come back together.
    """

    max_attempts: int = 3
    delay: float = 1.0
    factor: float = 2.0
    max_delay: float = 300.0
    jitter: bool = True

    def __post_init__(self) -> None:
        """Reject a policy that would never run the task.

        Raises
        ------
        ValueError
            If `max_attempts` is below 1.
        """
        if self.max_attempts < 1:
            raise ValueError(f"max_attempts must be at least 1, got {self.max_attempts}")

    def delay_after(self, attempt: int) -> float:
        """Compute the pause after a failed attempt.

        Parameters
        ----------
        attempt : int
            Number of the attempt that has failed, from 1.

        Returns
        -------
        float
            Seconds to wait, never above `max_delay`.
        """
        # The exponent is capped: a huge attempt number would overflow a float.
        value = min(self.delay * self.factor ** min(attempt - 1, 64), self.max_delay)
        return value * random.uniform(0.5, 1.0) if self.jitter else value
