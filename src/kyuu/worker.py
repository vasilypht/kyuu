"""The worker: takes tasks from queues, runs them, and records what came out.

One asyncio task per queue fetches deliveries, and every delivery runs in an asyncio task of its
own. A heartbeat renews the leases of everything that runs::

    _consume(queue) ──fetch──> _process(delivery) ──> _execute ──> ack
                                                         │
                                                         ├─ error ──> retry, or bury if it was the last attempt
                                                         └─ lost worker ──> lease expires ──> another worker

An attempt that lost its worker counts like a failed one. Otherwise a task that kills its process
would run forever.
"""

import asyncio
import contextlib
import contextvars
import dataclasses
import functools
import os
import socket
import time
import traceback
import uuid
from collections.abc import Awaitable, Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from typing import TYPE_CHECKING, cast

import structlog

from .backends import Backend, Delivery, Outcome
from .context import Context
from .errors import ConfigError, Reject, RetryLater, SerializationError
from .log import get_logger
from .message import Message
from .routing import AnyTask, Queue, Router
from .subtasks import Scope, current_task_id
from .waiting import ResultWatcher, Slot, Slots

if TYPE_CHECKING:
    from .app import App

logger = get_logger("kyuu.worker")

# Seconds one fetch may block. Bounds both the shutdown latency and the precision of delays.
_POLL_SECONDS = 0.5

# Pauses between attempts to record a result while the backend is unavailable.
_SETTLE_PAUSES = (0.1, 0.5, 2.0)

_MAX_FETCH_PAUSE = 30.0


@dataclasses.dataclass(frozen=True, slots=True)
class _Running:
    """A delivery that is being processed.

    Attributes
    ----------
    delivery : Delivery
        The leased message.
    slot : Slot
        Its place in the concurrency of the queue.
    """

    delivery: Delivery
    slot: Slot


class Worker:
    """Serves queues of an App in one event loop. Use it through :meth:`App.run_worker`.

    Parameters
    ----------
    app : App
        The application.
    queues : Sequence[str] | None
        Full names of the queues to serve. None means all.
    burst : bool
        Stop when nothing is ready to run.
    lease : float
        Seconds of silence after which other workers consider this one lost.
    grace : float
        Seconds to finish running tasks on shutdown.
    stop : asyncio.Event | None
        Set it to shut the worker down.

    Raises
    ------
    ConfigError
        If a queue is unknown, there are no queues, or names clash.
    """

    def __init__(
        self,
        app: "App",
        queues: Sequence[str] | None = None,
        *,
        burst: bool = False,
        lease: float = 30.0,
        grace: float = 30.0,
        stop: asyncio.Event | None = None,
    ) -> None:
        super().__init__()
        known = app.all_queues()
        names = list(dict.fromkeys(queues)) if queues is not None else list(known)
        if unknown := [name for name in names if name not in known]:
            raise ConfigError(f"unknown queues: {', '.join(unknown)}; known: {', '.join(known)}")
        if not names:
            raise ConfigError("the app has no queues; declare one with app.queue(...) or @app.task")
        self._app: App = app
        self._backend: Backend = app.backend
        self._queues: list[Queue] = [known[name] for name in names]
        self._tasks: dict[str, AnyTask] = app.all_tasks()
        self._burst: bool = burst
        self._lease: float = lease
        self._grace: float = grace
        self._stop: asyncio.Event = stop or asyncio.Event()
        self._consumer: str = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._states: dict[Router, object] = {}
        self._running: dict[asyncio.Task[None], _Running] = {}
        self._watcher: ResultWatcher = ResultWatcher(app.backend)
        self._pools: dict[Queue, ThreadPoolExecutor] = {}
        self._aborting: bool = False

    # --- lifecycle ---

    async def run(self) -> None:
        """Serve the queues until the stop event, or until they are empty in burst mode."""
        async with AsyncExitStack() as stack:
            await self._start_lifespans(stack)
            logger.info("worker started", worker=self._consumer, queues=[queue.name for queue in self._queues])
            helpers = [asyncio.create_task(self._heartbeat()), asyncio.create_task(self._watcher.run())]
            loops = [asyncio.create_task(self._consume(queue)) for queue in self._queues]
            try:
                _ = await asyncio.gather(*loops)
            finally:
                self._stop.set()
                # Fetches are never cancelled: a cancelled one could lose track of deliveries that
                # the backend has already leased to this consumer.
                _ = await asyncio.gather(*loops, return_exceptions=True)
                await self._drain()
                for helper in helpers:
                    _ = helper.cancel()
                _ = await asyncio.gather(*helpers, return_exceptions=True)
                for pool in self._pools.values():
                    pool.shutdown(wait=False, cancel_futures=True)
                await self._forget_consumer()
        logger.info("worker stopped", worker=self._consumer)

    async def _start_lifespans(self, stack: AsyncExitStack[bool | None]) -> None:
        """Enter lifespans from the App down, only of routers whose queues are served.

        Parameters
        ----------
        stack : AsyncExitStack[bool | None]
            Closes them in the reverse order.
        """
        for queue in self._queues:
            for router in reversed(list(queue.router.lineage())):
                if router in self._states:
                    continue
                if router.lifespan is not None:
                    self._states[router] = await stack.enter_async_context(router.lifespan())
                else:
                    self._states[router] = self._states[router.parent] if router.parent else None

    async def _drain(self) -> None:
        """Let running tasks finish, then return the late ones to their queues.

        Stops early when all that is left are parents waiting for subtasks. This worker takes no
        new tasks, so waiting on would only delay the shutdown, and the next run of such a parent
        attaches to the same subtasks.
        """
        if not self._running:
            return
        logger.info("waiting for running tasks", count=len(self._running), grace=self._grace)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._grace
        while self._running and (left := deadline - loop.time()) > 0:
            done, _ = await asyncio.wait(
                list(self._running), timeout=min(left, _POLL_SECONDS), return_when=asyncio.FIRST_COMPLETED
            )
            if not done and all(entry.slot.suspended for entry in self._running.values()):
                break
        if late := [job for job in self._running if not job.done()]:
            logger.warning("returning unfinished tasks to their queues", count=len(late))
            self._aborting = True
            for job in late:
                _ = job.cancel()
            _ = await asyncio.wait(late)

    async def _forget_consumer(self) -> None:
        """Unregister from the queues. A failure leaves only a stale name behind."""
        for queue in self._queues:
            try:
                await self._backend.forget_consumer(queue.name, self._consumer)
            except Exception:
                logger.debug("could not unregister", queue=queue.name, exc_info=True)

    async def _heartbeat(self) -> None:
        """Renew the leases of running tasks until cancelled."""
        while True:
            # Three times per lease, so that one lost renewal does no harm.
            await asyncio.sleep(self._lease / 3)
            if deliveries := [entry.delivery for entry in self._running.values()]:
                try:
                    await self._backend.extend(deliveries)
                except Exception:
                    logger.exception("could not extend leases")

    # --- fetching ---

    async def _consume(self, queue: Queue) -> None:
        """Fetch and start tasks of one queue, never more than its concurrency.

        Parameters
        ----------
        queue : Queue
            Queue to serve.
        """
        slots = Slots(queue.concurrency)
        failures = 0
        while not self._stop.is_set():
            if slots.free == 0:
                await self._wait_slot(slots)
                continue
            try:
                deliveries = await self._backend.fetch(
                    queue.name,
                    self._consumer,
                    limit=slots.free,
                    wait=0.01 if self._burst else _POLL_SECONDS,
                    lease=self._lease,
                )
                if self._burst and not deliveries and await self._is_idle():
                    self._stop.set()
            except Exception:
                if self._burst:  # a script or a test wants the error, not endless attempts
                    raise
                pause = min(2.0**failures, _MAX_FETCH_PAUSE)
                failures += 1
                logger.exception("queue is unavailable", queue=queue.name, retry_in=pause)
                with contextlib.suppress(TimeoutError):
                    _ = await asyncio.wait_for(self._stop.wait(), pause)
                continue
            failures = 0
            for delivery in deliveries:
                slot = Slot(slots)
                job = asyncio.create_task(self._process(queue, delivery, slot))
                self._running[job] = _Running(delivery, slot)
                job.add_done_callback(self._on_finished)

    async def _wait_slot(self, slots: Slots) -> None:
        """Wait until a task finishes or starts waiting for subtasks, or the worker stops.

        Parameters
        ----------
        slots : Slots
            Slots of the queue, all occupied.
        """
        slots.freed.clear()
        events = [asyncio.create_task(event.wait()) for event in (slots.freed, self._stop)]
        _ = await asyncio.wait(events, return_when=asyncio.FIRST_COMPLETED)
        for event in events:
            _ = event.cancel()

    async def _is_idle(self) -> bool:
        """Check whether a burst worker may stop.

        Returns
        -------
        bool
            True if nothing is running or ready in any served queue. Tasks of one queue may
            enqueue to another, so one empty queue is not enough.
        """
        if self._running:
            return False
        stats = [await self._backend.stats(queue.name) for queue in self._queues]
        return not self._running and not any(s.ready or s.running for s in stats)

    def _on_finished(self, job: asyncio.Task[None]) -> None:
        """Forget a finished task and report a result that could not be recorded.

        Parameters
        ----------
        job : asyncio.Task[None]
            The asyncio task of a delivery.
        """
        if entry := self._running.pop(job, None):
            entry.slot.release()
        if not job.cancelled() and (exc := job.exception()):
            # The lease will expire and the task will be delivered again.
            logger.error("could not record the result of a task", exc_info=exc)

    # --- executing ---

    async def _process(self, queue: Queue, delivery: Delivery, slot: Slot) -> None:
        """Run one attempt and record its outcome in the backend.

        Parameters
        ----------
        queue : Queue
            Queue the delivery came from.
        delivery : Delivery
            The leased message.
        slot : Slot
            Place of this attempt. Released by the caller.
        """
        try:
            message = Message.loads(delivery.payload)
        except SerializationError as exc:
            error = str(exc)
            logger.error("message is unreadable", queue=queue.name, error=error)
            await self._settle(lambda: self._backend.bury(delivery, delivery.payload, error))
            return

        # Every extra delivery means a worker that disappeared while running this attempt.
        message.attempt += delivery.deliveries - 1
        # This coroutine is an asyncio task of its own, so the fields do not leak to others.
        _ = structlog.contextvars.bind_contextvars(
            task_id=message.id, task=message.task, queue=message.queue, attempt=message.attempt
        )
        if message.parent is not None:
            _ = structlog.contextvars.bind_contextvars(parent_id=message.parent)
        _ = current_task_id.set(message.id)
        started = time.monotonic()
        task = self._tasks.get(message.task)
        retry = task.retry if task else queue.effective_retry
        limit = retry.max_attempts
        if message.attempt > limit:
            logger.error("task lost its worker too many times")
            error = "the worker was lost while running the last attempt"
            message.attempt -= 1
            await self._bury(delivery, message, error)
            return

        try:
            if task is None:
                # Usually a rolling deploy: a newer worker may know the task.
                raise ConfigError(f"unknown task {message.task!r}")
            await slot.acquire()
            result = await self._execute(queue, task, message, limit, slot)
        except asyncio.CancelledError as exc:
            if self._aborting:  # not the fault of the task, so the attempt is not spent
                await self._settle(lambda: self._backend.retry(delivery, message.dumps(), 0))
                return
            await self._fail(delivery, message, limit, 0, exc)
        except Reject as exc:
            error = f"rejected: {exc}"
            logger.warning("task rejected", reason=str(exc))
            await self._bury(delivery, message, error)
        except RetryLater as exc:
            await self._fail(delivery, message, limit, exc.delay, exc)
        except Exception as exc:
            await self._fail(delivery, message, limit, retry.delay_after(message.attempt), exc)
        else:
            logger.info("task succeeded", duration=round(time.monotonic() - started, 3))
            outcome = None if result is None else Outcome(message.id, result, message.result_ttl)
            await self._settle(lambda: self._backend.ack(delivery, outcome))
            self._watcher.check_now()

    async def _fail(self, delivery: Delivery, message: Message, limit: int, delay: float, exc: BaseException) -> None:
        """Schedule the next attempt, or bury the task if there are none left.

        Parameters
        ----------
        delivery : Delivery
            Delivery of the failed attempt.
        message : Message
            Its message.
        limit : int
            Most attempts the task may have.
        delay : float
            Seconds before the next attempt.
        exc : BaseException
            Why the attempt failed. A traceback is kept unless the task asked for a retry itself.
        """
        planned = isinstance(exc, RetryLater)
        error = str(exc) if planned else "".join(traceback.format_exception(exc))
        details: dict[str, object] = {"error": str(exc)} if planned else {"exc_info": exc}
        if message.attempt >= limit:
            logger.error("task failed, no attempts left", max_attempts=limit, **details)
            await self._bury(delivery, message, error)
            return
        logger.warning("task failed, will retry", retry_in=round(delay, 1), **details)
        again = dataclasses.replace(message, attempt=message.attempt + 1)
        await self._settle(lambda: self._backend.retry(delivery, again.dumps(), delay))

    async def _bury(self, delivery: Delivery, message: Message, error: str) -> None:
        """Move a task to the dead letters and tell its parent, if there is one waiting.

        Parameters
        ----------
        delivery : Delivery
            Delivery of the last attempt.
        message : Message
            Its message.
        error : str
            Why the task failed.
        """
        outcome = Outcome(message.id, error, message.result_ttl) if message.keep_result else None
        await self._settle(lambda: self._backend.bury(delivery, message.dumps(), error, outcome))
        self._watcher.check_now()

    async def _settle(self, operation: Callable[[], Awaitable[bool | None]]) -> None:
        """Record an outcome, surviving a short outage of the backend.

        Giving up on an ack would run a finished task again. The last error is raised.

        Parameters
        ----------
        operation : Callable[[], Awaitable[bool | None]]
            Call to the backend. False means that the lease was lost.
        """
        for pause in _SETTLE_PAUSES:
            try:
                result = await operation()
                break
            except Exception as exc:
                logger.warning("backend error", retry_in=pause, error=repr(exc))
                await asyncio.sleep(pause)
        else:
            result = await operation()
        if result is False:
            logger.warning("lease lost, another worker has taken the task over")

    async def _execute(
        self, queue: Queue, task: AnyTask, message: Message, max_attempts: int, slot: Slot
    ) -> str | None:
        """Call the function of a task through its middleware, within its timeout.

        Parameters
        ----------
        queue : Queue
            Queue whose threads run a sync function.
        task : AnyTask
            The task.
        message : Message
            Its message.
        max_attempts : int
            Value for the context.
        slot : Slot
            Place of the attempt, given away while it waits for subtasks.

        Returns
        -------
        str | None
            Encoded result, or None if nobody needs it.

        Raises
        ------
        Reject
            If the arguments do not fit the function or the result cannot be sent: they will not
            fit next time either.
        TimeoutError
            If it takes too long. The thread of a sync function runs on.
        """
        try:
            args, kwargs = task.codec.load(message.args, message.kwargs)
        except SerializationError as exc:
            raise Reject(str(exc)) from exc
        context = Context(
            id=message.id,
            task=message.task,
            queue=message.queue,
            attempt=message.attempt,
            max_attempts=max_attempts,
            enqueued_at=message.enqueued_at,
            args=args,
            kwargs=kwargs,
            headers=message.headers,
            # The home of the task may be a router that this worker does not serve, when the task
            # was sent to another queue with options(queue=...). Its lifespan is not running then.
            state=self._states.get(task.home.router),
            app_state=self._states.get(self._app),
            log=get_logger(f"kyuu.task.{message.task}"),
            parent=message.parent,
            scope=Scope(message.id, self._backend, self._watcher.wait, slot),
        )

        async def call(ctx: Context[object]) -> object:
            """Run the function itself, the innermost step.

            Parameters
            ----------
            ctx : Context[object]
                Context, possibly replaced by a middleware.

            Returns
            -------
            object
                Result of the function.
            """
            call_args = [ctx, *ctx.args] if task.takes_context else ctx.args
            if task.is_async:
                # `is_async` comes from inspect.iscoroutinefunction.
                return await cast("Awaitable[object]", task.fn(*call_args, **ctx.kwargs))
            variables = contextvars.copy_context()  # threads do not inherit them by themselves
            work = functools.partial(task.fn, *call_args, **ctx.kwargs)
            return await asyncio.get_running_loop().run_in_executor(self._pool(queue), variables.run, work)

        handler: Callable[[Context[object]], Awaitable[object]] = call
        for middleware in reversed(task.middleware_chain()):
            handler = functools.partial(middleware.on_execute, call_next=handler)
        async with asyncio.timeout(task.timeout) as limit:
            slot.timeout = limit
            try:
                result = await handler(context)
            finally:
                slot.timeout = None
        if not message.keep_result:
            return None
        try:
            return task.codec.dump_result(result)
        except SerializationError as exc:
            raise Reject(str(exc)) from exc

    def _pool(self, queue: Queue) -> ThreadPoolExecutor:
        """Return the threads for sync tasks of a queue, as many as its concurrency.

        Parameters
        ----------
        queue : Queue
            The queue. Separate pools keep a slow queue from blocking the others.

        Returns
        -------
        ThreadPoolExecutor
            Created on first use.
        """
        if queue not in self._pools:
            self._pools[queue] = ThreadPoolExecutor(queue.concurrency, thread_name_prefix=f"kyuu-{queue.name}")
        return self._pools[queue]
