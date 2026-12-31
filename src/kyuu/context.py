"""What a running task knows about itself."""

from dataclasses import dataclass

from structlog.stdlib import BoundLogger


@dataclass(frozen=True, slots=True)
class Context[S]:
    """Passed to a task whose first parameter is annotated with ``Context[...]``.

    Frozen, which also makes it covariant: a function that accepts ``Context[object]``, such as a
    middleware, works for tasks with any state.

    Attributes
    ----------
    id : str
        Task id, the same for all attempts.
    task : str
        Full task name.
    queue : str
        Full name of the queue the task was sent to.
    attempt : int
        Number of the current attempt, from 1.
    max_attempts : int
        The limit from the retry policy.
    enqueued_at : float
        Unix time of the first enqueueing, by the clock of the sender.
    args : list[object]
        Decoded positional arguments, without the context.
    kwargs : dict[str, object]
        Decoded keyword arguments.
    headers : dict[str, str]
        Metadata of the message.
    state : S
        What the lifespan of the nearest router yielded, or None without a lifespan.
    app_state : object
        What the lifespan of the App yielded, or None.
    log : BoundLogger
        Logger named after the task. Its records carry the id, queue and attempt.
    """

    id: str
    task: str
    queue: str
    attempt: int
    max_attempts: int
    enqueued_at: float
    args: list[object]
    kwargs: dict[str, object]
    headers: dict[str, str]
    state: S
    app_state: object
    log: BoundLogger
