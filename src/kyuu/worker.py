from __future__ import annotations

import asyncio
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
from typing import TYPE_CHECKING, Any

import structlog

from .backends import Delivery
from .context import Context
from .errors import ConfigError, Reject, RetryLater, SerializationError
from .log import get_logger
from .message import Message
from .retry import Retry
from .routing import DEFAULT_RETRY, Queue, Router, Task, Unset

if TYPE_CHECKING:
    from .app import App

logger = get_logger("kyuu.worker")

POLL = 0.5  # how long one fetch blocks: bounds shutdown latency and delayed-task precision


class Worker:
    def __init__(
        self,
        app: App,
        queues: Sequence[str] | None = None,
        *,
        burst: bool = False,
        lease: float = 30.0,
        grace: float = 30.0,
        stop: asyncio.Event | None = None,
    ) -> None:
        known = app.all_queues()
        names = list(dict.fromkeys(queues)) if queues is not None else list(known)
        if unknown := [name for name in names if name not in known]:
            raise ConfigError(f"unknown queues: {', '.join(unknown)}; known: {', '.join(known)}")
        if not names:
            raise ConfigError("the app has no queues")
        self.app = app
        self.backend = app.backend
        self.queues = [known[name] for name in names]
        self.tasks = app.all_tasks()
        self.burst = burst
        self.lease = lease
        self.grace = grace
        self.stop = stop or asyncio.Event()
        self.consumer = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._states: dict[Router, Any] = {}
        self._running: dict[asyncio.Task[None], Delivery] = {}
        self._pools: dict[Queue, ThreadPoolExecutor] = {}
        self._aborting = False

    # -- lifecycle ---------------------------------------------------------------------

    async def run(self) -> None:
        # The backend stays open: other code in this loop may be using it.
        async with AsyncExitStack() as stack:
            await self._start_lifespans(stack)
            logger.info(
                "worker started", worker=self.consumer, queues=[q.name for q in self.queues]
            )
            heartbeat = asyncio.create_task(self._heartbeat())
            loops = [asyncio.create_task(self._consume(queue)) for queue in self.queues]
            try:
                await asyncio.gather(*loops)
            finally:
                self.stop.set()
                # Fetches are never cancelled: a cancelled one could lose track of
                # deliveries that Redis has already assigned to this consumer.
                await asyncio.gather(*loops, return_exceptions=True)
                await self._drain()
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
                for pool in self._pools.values():
                    pool.shutdown(wait=False, cancel_futures=True)
                await self._forget()
        logger.info("worker stopped", worker=self.consumer)

    async def _start_lifespans(self, stack: AsyncExitStack[bool | None]) -> None:
        """Enter lifespans from the App down, only for routers whose queues are served."""
        for queue in self.queues:
            for router in reversed(list(queue.router.lineage())):
                if router in self._states:
                    continue
                if router.lifespan is not None:
                    self._states[router] = await stack.enter_async_context(router.lifespan())
                else:
                    self._states[router] = self._states[router.parent] if router.parent else None

    async def _drain(self) -> None:
        if not self._running:
            return
        logger.info("waiting for running tasks", count=len(self._running), grace=self.grace)
        _, late = await asyncio.wait(list(self._running), timeout=self.grace)
        if late:
            logger.warning("returning unfinished tasks to their queues", count=len(late))
            self._aborting = True
            for job in late:
                job.cancel()
            await asyncio.wait(late)

    async def _forget(self) -> None:
        for queue in self.queues:
            try:
                await self.backend.forget_consumer(queue.name, self.consumer)
            except Exception:
                logger.debug("could not unregister", queue=queue.name, exc_info=True)

    async def _heartbeat(self) -> None:
        while True:
            await asyncio.sleep(self.lease / 3)
            if deliveries := list(self._running.values()):
                try:
                    await self.backend.extend(deliveries)
                except Exception:
                    logger.exception("could not extend leases")

    # -- fetching ----------------------------------------------------------------------

    async def _consume(self, queue: Queue) -> None:
        mine: set[asyncio.Task[None]] = set()
        failures = 0
        while not self.stop.is_set():
            free = queue.concurrency - len(mine)
            if free == 0:
                await self._wait_slot(mine)
                continue
            try:
                deliveries = await self.backend.fetch(
                    queue.name,
                    self.consumer,
                    limit=free,
                    wait=0.01 if self.burst else POLL,
                    lease=self.lease,
                )
                if self.burst and not deliveries and await self._idle():
                    self.stop.set()
            except Exception:
                if self.burst:
                    raise
                pause = min(2.0**failures, 30.0)
                failures += 1
                logger.exception("queue is unavailable", queue=queue.name, retry_in=pause)
                await self._sleep(pause)
                continue
            failures = 0
            for delivery in deliveries:
                job = asyncio.create_task(self._process(queue, delivery))
                mine.add(job)
                self._running[job] = delivery
                job.add_done_callback(mine.discard)
                job.add_done_callback(self._finished)

    async def _wait_slot(self, jobs: set[asyncio.Task[None]]) -> None:
        stopping = asyncio.create_task(self.stop.wait())
        await asyncio.wait([*jobs, stopping], return_when=asyncio.FIRST_COMPLETED)
        stopping.cancel()

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self.stop.wait(), seconds)
        except TimeoutError:
            pass

    async def _idle(self) -> bool:
        if self._running:
            return False
        stats = [await self.backend.stats(queue.name) for queue in self.queues]
        return not self._running and not any(s.ready or s.running for s in stats)

    def _finished(self, job: asyncio.Task[None]) -> None:
        self._running.pop(job, None)
        if not job.cancelled() and (exc := job.exception()):
            # The lease will expire and the task will be delivered again.
            logger.error("could not record the result of a task", exc_info=exc)

    # -- executing ---------------------------------------------------------------------

    async def _process(self, queue: Queue, delivery: Delivery) -> None:
        try:
            message = Message.loads(delivery.payload)
        except SerializationError as exc:
            error = str(exc)
            logger.error("message is unreadable", queue=queue.name, error=error)
            await self._settle(lambda: self.backend.bury(delivery, delivery.payload, error))
            return

        # Every extra delivery means that a worker disappeared while running this attempt.
        # They count as attempts, otherwise a task that kills its worker would run forever.
        message.attempt += delivery.deliveries - 1
        # This coroutine is an asyncio task of its own, so the fields do not leak to others.
        structlog.contextvars.bind_contextvars(
            task_id=message.id,
            task=message.task,
            queue=message.queue,
            attempt=message.attempt,
        )
        started = time.perf_counter()
        task = self.tasks.get(message.task)
        retry = task.retry if task else _queue_retry(queue)
        if message.attempt > retry.max_attempts:
            logger.error("task lost its worker too many times")
            error = "the worker was lost while running the last attempt"
            message.attempt -= 1
            await self._settle(lambda: self.backend.bury(delivery, message.dumps(), error))
            return

        try:
            if task is None:
                # Usually a rolling deploy: a newer worker may know the task.
                raise ConfigError(f"unknown task {message.task!r}")
            await self._execute(queue, task, message, retry.max_attempts)
        except asyncio.CancelledError as exc:
            if self._aborting:
                await self._settle(lambda: self.backend.retry(delivery, message.dumps(), 0))
                return
            await self._fail(delivery, message, retry.max_attempts, 0, exc)
        except Reject as exc:
            error = f"rejected: {exc}"
            logger.warning("task rejected", reason=str(exc))
            await self._settle(lambda: self.backend.bury(delivery, message.dumps(), error))
        except RetryLater as exc:
            await self._fail(delivery, message, retry.max_attempts, exc.delay, exc)
        except Exception as exc:
            delay = retry.delay_after(message.attempt)
            await self._fail(delivery, message, retry.max_attempts, delay, exc)
        else:
            logger.info("task succeeded", duration=round(time.perf_counter() - started, 3))
            await self._settle(lambda: self.backend.ack(delivery))

    async def _fail(
        self, delivery: Delivery, message: Message, limit: int, delay: float, exc: BaseException
    ) -> None:
        planned = isinstance(exc, RetryLater)
        error = str(exc) if planned else "".join(traceback.format_exception(exc))
        details: dict[str, Any] = {"error": str(exc)} if planned else {"exc_info": exc}
        if message.attempt >= limit:
            logger.error("task failed, no attempts left", max_attempts=limit, **details)
            await self._settle(lambda: self.backend.bury(delivery, message.dumps(), error))
            return
        logger.warning("task failed, will retry", retry_in=round(delay, 1), **details)
        again = dataclasses.replace(message, attempt=message.attempt + 1)
        await self._settle(lambda: self.backend.retry(delivery, again.dumps(), delay))

    async def _settle(self, operation: Callable[[], Awaitable[Any]]) -> None:
        """Survive short backend outages: a lost ack would mean running the task twice."""
        for pause in (0.1, 0.5, 2.0):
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
        self, queue: Queue, task: Task[Any, Any, Any], message: Message, max_attempts: int
    ) -> Any:
        # Arguments that do not fit now will not fit on the next attempt either.
        try:
            args, kwargs = task.codec.load(message.args, message.kwargs)
        except SerializationError as exc:
            raise Reject(str(exc)) from exc
        state = self._states.get(task.home.router)
        ctx: Context[Any] = Context(
            id=message.id,
            task=message.task,
            queue=message.queue,
            attempt=message.attempt,
            max_attempts=max_attempts,
            enqueued_at=message.enqueued_at,
            args=args,
            kwargs=kwargs,
            headers=message.headers,
            state=state,
            app_state=self._states.get(self.app),
            log=get_logger(f"kyuu.task.{message.task}"),
        )

        async def call(ctx: Context[Any]) -> Any:
            args = [ctx, *ctx.args] if task.takes_context else ctx.args
            if task.is_async:
                return await task.fn(*args, **ctx.kwargs)
            work = functools.partial(contextvars.copy_context().run, task.fn, *args, **ctx.kwargs)
            return await asyncio.get_running_loop().run_in_executor(self._pool(queue), work)

        handler: Callable[[Context[Any]], Awaitable[Any]] = call
        for middleware in reversed(task.middleware_chain()):
            handler = functools.partial(middleware.on_execute, call_next=handler)
        async with asyncio.timeout(task.timeout):
            return await handler(ctx)

    def _pool(self, queue: Queue) -> ThreadPoolExecutor:
        if queue not in self._pools:
            self._pools[queue] = ThreadPoolExecutor(
                queue.concurrency, thread_name_prefix=f"kyuu-{queue.name}"
            )
        return self._pools[queue]


def _queue_retry(queue: Queue) -> Retry:
    for value in (queue.retry, *(router.retry for router in queue.router.lineage())):
        if not isinstance(value, Unset):
            return value
    return DEFAULT_RETRY
