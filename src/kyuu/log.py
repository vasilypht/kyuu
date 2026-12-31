"""Structured logs on top of structlog.

kyuu loggers end in the standard `logging` module and never touch the global structlog
configuration, so an application that embeds kyuu keeps full control of its output.
`configure_logging` is what the CLI uses.
"""

from __future__ import annotations

import logging
import sys
from collections.abc import MutableMapping
from typing import Any, Literal, TextIO, cast

import structlog
from structlog.stdlib import BoundLogger
from structlog.typing import EventDict, Processor

LogFormat = Literal["console", "json"]

_ATTRIBUTE = "kyuu_event"


def _to_stdlib(
    _: Any, __: str, event_dict: MutableMapping[str, Any]
) -> tuple[tuple[str], dict[str, Any]]:
    """Readable text for any handler, the original fields for our formatter."""
    options = {k: event_dict.pop(k) for k in ("exc_info", "stack_info") if k in event_dict}
    fields = dict(event_dict)
    event = str(event_dict.pop("event", ""))
    text = " ".join([event, *(f"{k}={v!r}" for k, v in event_dict.items())])
    return (text,), {**options, "extra": {_ATTRIBUTE: fields}}


def _restore_fields(_: Any, __: str, event_dict: EventDict) -> EventDict:
    record: logging.LogRecord = event_dict["_record"]
    event_dict.pop(_ATTRIBUTE, None)
    event_dict.update(getattr(record, _ATTRIBUTE, {}))
    return event_dict


def get_logger(name: str) -> BoundLogger:
    return cast(
        BoundLogger,
        structlog.wrap_logger(
            logging.getLogger(name),
            processors=[
                structlog.stdlib.filter_by_level,
                structlog.contextvars.merge_contextvars,
                structlog.stdlib.PositionalArgumentsFormatter(),
                _to_stdlib,
            ],
            wrapper_class=BoundLogger,
            context_class=dict,
        ).bind(),
    )


def configure_logging(
    format: LogFormat = "console", level: str | int = "INFO", stream: TextIO | None = None
) -> None:
    """Send the logs of the whole process to `stream` (stderr) as text or as JSON lines.

    Records of other libraries get the same format, and everything logged inside a task
    carries its `task_id`, `task`, `queue` and `attempt`.
    """
    stream = stream or sys.stderr
    timestamp: Processor
    output: list[Processor]
    if format == "json":
        timestamp = structlog.processors.TimeStamper(fmt="iso", utc=True)
        output = [
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(ensure_ascii=False),
        ]
    else:
        timestamp = structlog.processors.TimeStamper(fmt="%Y-%m-%d %H:%M:%S", utc=False)
        output = [
            structlog.dev.ConsoleRenderer(
                colors=stream is not None and stream.isatty(),
                # The default prints local variables if rich is installed: they may be secret.
                exception_formatter=structlog.dev.plain_traceback,
            )
        ]
    handler = logging.StreamHandler(stream)
    handler.setFormatter(
        structlog.stdlib.ProcessorFormatter(
            foreign_pre_chain=[
                structlog.contextvars.merge_contextvars,
                structlog.stdlib.ExtraAdder(),
                _restore_fields,
                # After the fields, so that a task cannot overwrite them by accident.
                structlog.stdlib.add_log_level,
                structlog.stdlib.add_logger_name,
                timestamp,
            ],
            processors=[structlog.stdlib.ProcessorFormatter.remove_processors_meta, *output],
        )
    )
    root = logging.getLogger()
    for old in list(root.handlers):
        root.removeHandler(old)
    root.addHandler(handler)
    root.setLevel(level)
