from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Retry:
    """Exponential backoff. `max_attempts` includes the first run."""

    max_attempts: int = 3
    delay: float = 1.0
    factor: float = 2.0
    max_delay: float = 300.0
    jitter: bool = True

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")

    def delay_after(self, attempt: int) -> float:
        """Seconds to wait after the given (1-based) attempt has failed."""
        # The exponent is capped so that huge attempt numbers cannot overflow a float.
        value = min(self.delay * self.factor ** min(attempt - 1, 64), self.max_delay)
        return value * random.uniform(0.5, 1.0) if self.jitter else value
