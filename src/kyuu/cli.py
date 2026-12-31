from __future__ import annotations

import argparse
import asyncio
import importlib
import os
import signal
import subprocess
import sys
import time
from collections.abc import Coroutine, Sequence
from typing import Any

from .app import App
from .errors import KyuuError
from .log import configure_logging, get_logger
from .message import Message

QUICK_EXIT = 5.0  # a child that dies sooner is misconfigured, restarting it is pointless


def load_app(path: str) -> App:
    module_name, _, attribute = path.partition(":")
    sys.path.insert(0, os.getcwd())
    module = importlib.import_module(module_name)
    app = getattr(module, attribute or "app", None)
    if not isinstance(app, App):
        raise KyuuError(f"{path!r} is not a kyuu App; expected something like 'package.module:app'")
    return app


async def _closing(app: App, command: Coroutine[Any, Any, None]) -> None:
    try:
        await command
    finally:
        await app.close()


async def _run(app: App, args: argparse.Namespace) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signum, stop.set)
        except NotImplementedError:  # Windows
            signal.signal(signum, lambda *_: loop.call_soon_threadsafe(stop.set))
    await app.run_worker(
        args.queues, burst=args.burst, lease=args.lease, grace=args.grace, stop=stop
    )


def _supervise(argv: Sequence[str], count: int) -> int:
    """Run `count` single-process workers and replace the ones that crash."""
    command = [sys.executable, "-m", "kyuu", *argv, "--workers", "1"]
    stopping = False

    def request_stop(*_: object) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    children = [(subprocess.Popen(command), time.monotonic()) for _ in range(count)]
    code = 0
    while children and not stopping:
        time.sleep(0.2)
        for child, started in list(children):
            status = child.poll()
            if status is None:
                continue
            children.remove((child, started))
            if status == 0:
                continue
            if time.monotonic() - started < QUICK_EXIT:
                code, stopping = 1, True
                break
            get_logger("kyuu.cli").error("worker died, replacing", pid=child.pid, status=status)
            children.append((subprocess.Popen(command), time.monotonic()))
    for child, _ in children:
        if child.poll() is None:
            child.send_signal(signal.SIGTERM)
    for child, _ in children:
        child.wait()
    return code


async def _stats(app: App) -> None:
    names = list(app.all_queues())
    width = max([len(name) for name in names] + [5])
    print(f"{'QUEUE':<{width}}  {'READY':>7} {'DELAYED':>7} {'RUNNING':>7} {'DEAD':>7}")
    for name in names:
        s = await app.backend.stats(name)
        print(f"{name:<{width}}  {s.ready:>7} {s.delayed:>7} {s.running:>7} {s.dead:>7}")


async def _dead(app: App, queue: str, limit: int) -> None:
    for letter in await app.backend.dead_letters(queue, limit):
        try:
            message = Message.loads(letter.payload)
            what = f"{message.task} args={message.args} kwargs={message.kwargs}"
        except KyuuError:
            what = letter.payload
        reason = letter.error.strip().splitlines()[-1] if letter.error.strip() else ""
        print(f"{letter.id}  {what}\n    {reason}")


async def _requeue(app: App, queue: str, ids: list[str]) -> None:
    print(f"requeued: {await app.requeue_dead(queue, ids or None)}")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="kyuu")
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="start workers")
    run.add_argument("app", help="for example package.module:app")
    run.add_argument(
        "--queues",
        type=lambda v: [q.strip() for q in v.split(",") if q.strip()],
        default=None,
        help="comma-separated names, all queues by default",
    )
    run.add_argument("--workers", type=int, default=1, help="number of processes")
    run.add_argument("--burst", action="store_true", help="exit when nothing is ready to run")
    run.add_argument(
        "--lease",
        type=float,
        default=30.0,
        help="seconds after which a silent worker is considered lost",
    )
    run.add_argument(
        "--grace", type=float, default=30.0, help="seconds to finish running tasks on shutdown"
    )
    run.add_argument(
        "--log-level",
        default="INFO",
        type=str.upper,
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
    )
    run.add_argument("--log-format", default="console", choices=["console", "json"])

    stats = commands.add_parser("stats", help="show queue sizes")
    stats.add_argument("app")

    dead = commands.add_parser("dead", help="list dead letters")
    dead.add_argument("app")
    dead.add_argument("queue")
    dead.add_argument("--limit", type=int, default=100)

    requeue = commands.add_parser("requeue", help="run dead letters again")
    requeue.add_argument("app")
    requeue.add_argument("queue")
    requeue.add_argument("ids", nargs="*", help="all of them by default")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    args = _parser().parse_args(argv)
    configure_logging(getattr(args, "log_format", "console"), getattr(args, "log_level", "WARNING"))
    try:
        app = load_app(args.app)
        if args.command == "run" and args.workers > 1:
            return _supervise(argv, args.workers)
        if args.command == "run":
            asyncio.run(_closing(app, _run(app, args)))
        elif args.command == "stats":
            asyncio.run(_closing(app, _stats(app)))
        elif args.command == "dead":
            asyncio.run(_closing(app, _dead(app, args.queue, args.limit)))
        else:
            asyncio.run(_closing(app, _requeue(app, args.queue, args.ids)))
    except KyuuError as exc:
        print(f"kyuu: {exc}", file=sys.stderr)
        return 1
    return 0
