"""The ``kyuu`` command.

Examples
--------
::

    kyuu run app:app --queues emails,reports --workers 4 --log-format json
    kyuu stats app:app
    kyuu dead app:app emails
    kyuu requeue app:app emails 1798729253705-0
"""

import argparse
import asyncio
import importlib
import os
import signal
import subprocess
import sys
import time
from collections.abc import Awaitable, Sequence
from types import FrameType

from .app import App
from .errors import ConfigError, KyuuError
from .log import LogFormat, configure_logging, get_logger
from .message import Message

# A worker process that dies sooner is misconfigured, and restarting it would only repeat the error.
_QUICK_EXIT_SECONDS = 5.0


class _Arguments(argparse.Namespace):
    """Parsed command line. Which attributes are set depends on `command`.

    Attributes
    ----------
    command : str
        Subcommand.
    app : str
        Path to the App, ``package.module:attribute``.
    queue : str
        Queue of ``dead`` and ``requeue``.
    ids : list[str]
        Dead letters to requeue; empty for all.
    limit : int
        Most dead letters to list.
    queues : list[str] | None
        Queues to serve; None for all.
    workers : int
        Number of processes.
    burst : bool
        Whether to exit when nothing is ready.
    lease : float
        Lease in seconds.
    grace : float
        Shutdown time in seconds.
    log_level : str
        Lowest level to write.
    log_format : LogFormat
        Output format.
    """

    command: str
    app: str
    queue: str
    ids: list[str]
    limit: int
    queues: list[str] | None
    workers: int
    burst: bool
    lease: float
    grace: float
    log_level: str = "WARNING"
    log_format: LogFormat = "console"


def load_app(path: str) -> App:
    """Import an App by its path, looking in the current directory first.

    Parameters
    ----------
    path : str
        ``package.module:attribute``. The attribute defaults to ``app``.

    Returns
    -------
    App
        The application.

    Raises
    ------
    ConfigError
        If the attribute is missing or is not an App. Errors of the import itself pass through.
    """
    module_name, _, attribute = path.partition(":")
    sys.path.insert(0, os.getcwd())
    module = importlib.import_module(module_name)
    app: object = getattr(module, attribute or "app", None)
    if not isinstance(app, App):
        raise ConfigError(f"{path!r} is not a kyuu App; expected something like 'package.module:app'")
    return app


async def _run(app: App, args: _Arguments) -> None:
    """Run one worker until SIGINT or SIGTERM.

    Parameters
    ----------
    app : App
        The application.
    args : _Arguments
        Options of ``run``.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signum, stop.set)
        except NotImplementedError:  # Windows
            _ = signal.signal(signum, lambda *_: loop.call_soon_threadsafe(stop.set))
    await app.run_worker(args.queues, burst=args.burst, lease=args.lease, grace=args.grace, stop=stop)


def _supervise(argv: Sequence[str], count: int) -> int:
    """Run several worker processes and replace the ones that crash.

    Parameters
    ----------
    argv : Sequence[str]
        The original command line, repeated for every child with ``--workers 1``.
    count : int
        Number of processes.

    Returns
    -------
    int
        Exit code: 1 if a child failed right after its start, else 0.
    """
    command = [sys.executable, "-m", "kyuu", *argv, "--workers", "1"]
    stopping = False

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        """Remember a signal. The loop below reacts to it.

        Parameters
        ----------
        _signum : int
            Unused.
        _frame : FrameType | None
            Unused.
        """
        nonlocal stopping
        stopping = True

    _ = signal.signal(signal.SIGINT, request_stop)
    _ = signal.signal(signal.SIGTERM, request_stop)
    children = [(subprocess.Popen(command), time.monotonic()) for _ in range(count)]
    code = 0
    while children and not stopping:
        time.sleep(0.2)
        for child, started in list(children):
            status = child.poll()
            if status is None:
                continue
            children.remove((child, started))
            if status == 0:  # a burst worker that has finished
                continue
            if time.monotonic() - started < _QUICK_EXIT_SECONDS:
                code, stopping = 1, True
                break
            get_logger("kyuu.cli").error("worker died, replacing", pid=child.pid, status=status)
            children.append((subprocess.Popen(command), time.monotonic()))
    for child, _ in children:
        if child.poll() is None:
            child.send_signal(signal.SIGTERM)
    for child, _ in children:
        _ = child.wait()
    return code


async def _print_stats(app: App) -> None:
    """Print a table with the sizes of all queues.

    Parameters
    ----------
    app : App
        The application.
    """
    names = list(app.all_queues())
    width = max([len(name) for name in names] + [5])
    print(f"{'QUEUE':<{width}}  {'READY':>7} {'DELAYED':>7} {'RUNNING':>7} {'DEAD':>7}")
    for name in names:
        stats = await app.backend.stats(name)
        print(f"{name:<{width}}  {stats.ready:>7} {stats.delayed:>7} {stats.running:>7} {stats.dead:>7}")


async def _print_dead(app: App, queue: str, limit: int) -> None:
    """Print dead letters with their arguments and the last line of the error.

    Parameters
    ----------
    app : App
        The application.
    queue : str
        Full queue name.
    limit : int
        Most letters to print.
    """
    for letter in await app.backend.dead_letters(queue, limit):
        try:
            message = Message.loads(letter.payload)
            what = f"{message.task} args={message.args} kwargs={message.kwargs}"
        except KyuuError:
            what = letter.payload
        lines = letter.error.strip().splitlines()
        print(f"{letter.id}  {what}\n    {lines[-1] if lines else ''}")


async def _requeue(app: App, queue: str, ids: Sequence[str]) -> None:
    """Move dead letters back to their queue.

    Parameters
    ----------
    app : App
        The application.
    queue : str
        Full queue name.
    ids : Sequence[str]
        Letters to move. Empty means all.
    """
    print(f"requeued: {await app.requeue_dead(queue, ids or None)}")


async def _closing(app: App, command: Awaitable[None]) -> None:
    """Run a command and close the connections of the app after it.

    Parameters
    ----------
    app : App
        The application.
    command : Awaitable[None]
        What to run.
    """
    try:
        await command
    finally:
        await app.close()


def _split_names(value: str) -> list[str]:
    """Parse a comma-separated option.

    Parameters
    ----------
    value : str
        For example ``"emails, reports"``.

    Returns
    -------
    list[str]
        Names without spaces and empty items.
    """
    return [name.strip() for name in value.split(",") if name.strip()]


def _build_parser() -> argparse.ArgumentParser:
    """Describe the command line.

    Returns
    -------
    argparse.ArgumentParser
        Parser with all subcommands.
    """
    parser = argparse.ArgumentParser(prog="kyuu", description="Typed task queues for Python.")
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="start workers")
    _ = run.add_argument("app", help="for example package.module:app")
    _ = run.add_argument("--queues", type=_split_names, help="comma-separated names, all queues by default")
    _ = run.add_argument("--workers", type=int, default=1, help="number of processes")
    _ = run.add_argument("--burst", action="store_true", help="exit when nothing is ready to run")
    _ = run.add_argument(
        "--lease", type=float, default=30.0, help="seconds after which a silent worker is considered lost"
    )
    _ = run.add_argument("--grace", type=float, default=30.0, help="seconds to finish running tasks on shutdown")
    levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    _ = run.add_argument("--log-level", default="INFO", type=str.upper, choices=levels)
    _ = run.add_argument("--log-format", default="console", choices=["console", "json"])

    stats = commands.add_parser("stats", help="show queue sizes")
    _ = stats.add_argument("app")

    dead = commands.add_parser("dead", help="list dead letters")
    _ = dead.add_argument("app")
    _ = dead.add_argument("queue")
    _ = dead.add_argument("--limit", type=int, default=100)

    requeue = commands.add_parser("requeue", help="run dead letters again")
    _ = requeue.add_argument("app")
    _ = requeue.add_argument("queue")
    _ = requeue.add_argument("ids", nargs="*", help="all of them by default")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the command line.

    Parameters
    ----------
    argv : Sequence[str] | None
        Arguments without the program name. None takes them from the process.

    Returns
    -------
    int
        Exit code: 1 for a configuration error, which is printed to stderr without a traceback.
    """
    argv = list(sys.argv[1:] if argv is None else argv)
    args = _build_parser().parse_args(argv, namespace=_Arguments())
    configure_logging(args.log_format, args.log_level)
    try:
        app = load_app(args.app)
        if args.command == "run" and args.workers > 1:
            return _supervise(argv, args.workers)
        if args.command == "run":
            command = _run(app, args)
        elif args.command == "stats":
            command = _print_stats(app)
        elif args.command == "dead":
            command = _print_dead(app, args.queue, args.limit)
        else:
            command = _requeue(app, args.queue, args.ids)
        asyncio.run(_closing(app, command))
    except KyuuError as exc:
        print(f"kyuu: {exc}", file=sys.stderr)
        return 1
    return 0
