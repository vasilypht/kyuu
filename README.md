<p align="center"><img src="assets/mascot.svg" width="240" alt="kyuu, a fox with a parcel"></p>

# kyuu

Typed task queues for Python: many queues in one app, async and sync.

> Early development. The API may change and there is no release on PyPI yet.

```python
from kyuu import App

app = App("redis://localhost")
emails = app.queue("emails", concurrency=50)
reports = app.queue("reports", concurrency=2)


@emails.task
async def send_email(user_id: int) -> None: ...


@reports.task(timeout=600)
def build_report(report_id: int) -> None: ...  # sync functions run in threads
```

```python
await send_email.enqueue(42)  # arguments are checked by mypy and pyright
build_report.enqueue_sync(7)  # no event loop needed: Django, Flask, scripts
await send_email.options(delay=60).enqueue(42)  # in a minute
await send_email(42)  # a plain call, no queue involved
```

```bash
kyuu run app:app                                # all queues in one process
kyuu run app:app --queues reports --workers 4   # or split them as you like
```

## Routers, lifespan and context

A router knows nothing about the app and owns its resources. Workers start only the lifespans
of the queues they serve, and code that only enqueues starts none.

```python
@dataclass
class State:
    payments: PaymentClient


@asynccontextmanager
async def lifespan():
    async with PaymentClient() as client:
        yield State(client)


billing = Router("billing", lifespan=lifespan)
invoices = billing.queue("invoices", concurrency=10)


@invoices.task
async def charge(ctx: Context[State], invoice_id: int) -> None:
    ctx.log.info("charging", invoice_id=invoice_id)
    await ctx.state.payments.charge(invoice_id)


app.include_router(billing)
await charge.enqueue(1)  # queue "billing.invoices", task "billing.charge"
```

The context is optional: annotate the first parameter with `Context[...]` to receive it.
Give other first parameters a real type: mypy and pyright take `Any` and `object` for a context.
`ctx.state` comes from the nearest router with a lifespan, `ctx.app_state` from the app.

In a web app, call `await app.close()` on shutdown to close the connections that `enqueue` opened.

## Arguments

Messages are plain JSON, and the annotations of the task tell the worker how to restore values:

```python
@reports.task
async def export(day: date, owner: UUID, filters: Filters, formats: set[Format]) -> None: ...
```

Supported besides JSON types: `datetime`, `date`, `time`, `timedelta`, `UUID`, `Decimal`, `bytes`,
enums, dataclasses, `TypedDict`, Pydantic v2 models, and lists, sets, tuples, dicts and unions of
them. `enqueue` checks that every value would arrive unchanged and raises `SerializationError`
otherwise, for example when a date is passed to a parameter without an annotation. The only
exception: without a `tuple` annotation, a tuple arrives as a list.

When you change the signature of a task, remember that the old messages are still in the queue.
A message that does not fit becomes a dead letter right away.

## Subtasks

A task can split its work and wait for the parts:

```python
@videos.task(result_ttl=3600)  # keep results for an hour instead of a day
async def convert(url: str, height: int) -> str: ...


@videos.task
async def publish(ctx: Context[State], url: str) -> None:
    preview = await ctx.spawn(make_preview, url)

    async with ctx.group() as group:  # leaves the block when all of them are done
        small = group.spawn(convert, url, height=480)
        large = group.spawn(convert, url, height=1080)

    await ctx.state.site.publish(small.value, large.value, await preview.result())
```

`value` and `result()` have the return type of the subtask. Waiting is optional.

- **A waiting parent does not block its queue.** It gives its concurrency slot to others, and its
  `timeout` stands still. It does stay in memory, so thousands of parents waiting at once cost RAM.
- **Finished work is not repeated.** If the parent runs again, the same calls attach to the subtasks
  that exist already. A call is recognized by its task and arguments; when the arguments differ
  between attempts, name it: `ctx.options(key="preview").spawn(...)`.
- **A failed subtask** raises `ChildFailed` in the parent after its own retries. A group first waits
  for the others and then raises an `ExceptionGroup`: catch it with `except* ChildFailed`. When the
  parent is retried, failed subtasks start anew.
- **`result_ttl`** is the time to keep a result after the subtask finishes, a day by default. Set it
  on the app, a router, a queue or a task, or for one call with `ctx.options(result_ttl=60)`. `None`
  keeps results forever. It has to cover the retries of the parent: if a result is gone, waiting
  raises `ResultExpired`, and a repeated call runs the subtask again.
- Results are stored in Redis, so return a link to a large file and not the file.
- A sync task creates subtasks with `ctx.spawn_sync(...)` but cannot wait for them.

An ordinary `enqueue` inside a task stores no result and only remembers the parent: see
`ctx.parent` and `parent_id` in the logs.

## Failures

- `Retry(max_attempts=3, delay=1, factor=2, max_delay=300)` can be set on the app, a router, a
  queue or a task. The innermost one wins, and so does `timeout` (600 seconds by default).
- `raise RetryLater(60)` picks the delay by hand, `raise Reject("why")` gives up at once.
- Tasks that run out of attempts become dead letters. `kyuu dead app:app QUEUE` lists them and
  `kyuu requeue app:app QUEUE` runs them again. `kyuu stats app:app` shows queue sizes.

## Middleware

```python
class Timing(Middleware):
    def on_enqueue(self, message: Message) -> None:
        message.headers["request_id"] = request_id.get()

    async def on_execute(self, ctx, call_next):  # around every attempt
        start = perf_counter()
        try:
            return await call_next(ctx)
        finally:
            ctx.log.info("timing", seconds=perf_counter() - start)
```

## Logs

```bash
kyuu run app:app --log-format console   # readable, colored in a terminal; the default
kyuu run app:app --log-format json      # one JSON object per line
```

`ctx.log` is a [structlog](https://www.structlog.org) logger. Everything logged inside a task,
including records of other libraries, carries `task_id`, `task`, `queue` and `attempt`:

```json
{"event": "charging", "task_id": "0b9d...", "task": "billing.charge", "queue": "billing.invoices", "attempt": 1, "invoice_id": 7, "level": "info", "logger": "kyuu.task.billing.charge", "timestamp": "2026-12-31T15:00:00Z"}
```

If you run the worker from your own code, kyuu writes to the standard `logging` module and changes
no settings. Call `kyuu.configure_logging("json")` to get the same output as from the CLI.

## Testing your tasks

```python
with app.test_mode():  # an empty in-memory backend
    await send_email.enqueue(42)
    await app.run_worker(burst=True)  # returns when nothing is ready to run
```

## What is guaranteed

Delivery is **at least once**: a task may run twice, so make tasks idempotent.

- A worker holds a task on a lease (30 seconds by default) and keeps renewing it. If the worker
  dies, another one takes the task over after the lease expires. This counts as an attempt.
- Blocking the event loop for longer than the lease stops the renewal, and the task may start a
  second time elsewhere. Use a sync `def` for blocking code.
- On SIGTERM a worker finishes running tasks for up to `--grace` seconds and returns the rest to
  the queue.
- A sync task cannot be interrupted. After a timeout it is marked as failed, but its thread runs
  to the end.
- Tasks are as durable as your Redis. Without AOF a Redis crash can lose recent ones.
- Results are stored only for subtasks created with `spawn`.

Requires Python 3.12+ and Redis 6.2+.

## Development

```bash
uv sync
uv run pytest                      # unit tests
uv run pytest -m integration -n 4  # needs redis-server in PATH
```
