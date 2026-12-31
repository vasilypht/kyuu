from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

S = TypeVar("S")

Logger = logging.LoggerAdapter[logging.Logger]


@dataclass(slots=True)
class Context(Generic[S]):
    """Passed to a task whose first parameter is annotated with `Context[...]`.

    `state` is what the lifespan of the nearest router yielded, `app_state` is what the
    lifespan of the App yielded.
    """

    id: str
    task: str
    queue: str
    attempt: int
    max_attempts: int
    enqueued_at: float
    args: list[Any]
    kwargs: dict[str, Any]
    headers: dict[str, str]
    state: S
    app_state: Any
    log: Logger
