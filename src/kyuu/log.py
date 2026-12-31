"""Structured logs on top of structlog.

kyuu loggers end in the standard :mod:`logging` module and never touch the global structlog
configuration, so an application that embeds kyuu keeps full control of its output. The formats
apply only after :func:`configure_logging`, which the CLI calls::

    ctx.log.info("charging", amount=5) ──┐
                                         ├─> logging ──> formatter ──> console or JSON
    logging.getLogger("httpx").info() ───┘
"""

import logging
import sys
from collections.abc import MutableMapping
from typing import Literal, TextIO, cast

import structlog
from structlog.stdlib import BoundLogger
from structlog.typing import EventDict, Processor

type LogFormat = Literal["console", "json"]

# Attribute of a LogRecord with the original fields. One attribute instead of one per field:
# logging refuses extras such as "name" or "message" that a record already has.
_ATTRIBUTE = "kyuu_event"


def _to_stdlib(
    _logger: object, _method: str, event_dict: MutableMapping[str, object]
) -> tuple[tuple[str], dict[str, object]]:
    """Turn a structlog event into arguments of a standard logging call.

    Parameters
    ----------
    _logger : object
        Unused, part of the structlog processor signature.
    _method : str
        Unused, part of the structlog processor signature.
    event_dict : MutableMapping[str, object]
        The event with its fields.

    Returns
    -------
    tuple[tuple[str], dict[str, object]]
        Text readable with any handler, and keyword arguments that carry the original fields.
    """
    options = {key: event_dict.pop(key) for key in ("exc_info", "stack_info") if key in event_dict}
    fields = dict(event_dict)
    event = str(event_dict.pop("event", ""))
    text = " ".join([event, *(f"{key}={value!r}" for key, value in event_dict.items())])
    return (text,), {**options, "extra": {_ATTRIBUTE: fields}}


def _restore_fields(_logger: object, _method: str, event_dict: EventDict) -> EventDict:
    """Put the fields saved by :func:`_to_stdlib` back into the event.

    Parameters
    ----------
    _logger : object
        Unused, part of the structlog processor signature.
    _method : str
        Unused, part of the structlog processor signature.
    event_dict : EventDict
        Event built from a LogRecord.

    Returns
    -------
    EventDict
        The same event with the original text and fields.
    """
    record = cast("logging.LogRecord", event_dict["_record"])  # set by ProcessorFormatter
    _ = event_dict.pop(_ATTRIBUTE, None)  # a duplicate added by ExtraAdder
    event_dict.update(getattr(record, _ATTRIBUTE, {}))
    return event_dict


def get_logger(name: str) -> BoundLogger:
    """Create a structlog logger that writes to the standard logger of the same name.

    Parameters
    ----------
    name : str
        Logger name, for example ``"kyuu.worker"``.

    Returns
    -------
    BoundLogger
        Logger that accepts fields as keyword arguments.
    """
    logger = structlog.wrap_logger(
        logging.getLogger(name),
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.PositionalArgumentsFormatter(),
            _to_stdlib,
        ],
        wrapper_class=BoundLogger,
        context_class=dict,
    )
    return cast("BoundLogger", logger.bind())  # bind() returns `wrapper_class`


def configure_logging(format: LogFormat = "console", level: str | int = "INFO", stream: TextIO | None = None) -> None:
    """Set up the logs of the whole process, replacing the handlers of the root logger.

    Records of other libraries get the same format, and everything logged inside a task carries
    its ``task_id``, ``task``, ``queue`` and ``attempt``.

    Parameters
    ----------
    format : LogFormat
        ``"console"`` for people, colored in a terminal, or ``"json"`` with an object per line.
    level : str | int
        Lowest level to write.
    stream : TextIO | None
        Where to write. None means stderr.
    """
    stream = stream or sys.stderr
    timestamp: Processor
    output: list[Processor]
    if format == "json":
        timestamp = structlog.processors.TimeStamper(fmt="iso", utc=True)
        output = [structlog.processors.format_exc_info, structlog.processors.JSONRenderer(ensure_ascii=False)]
    else:
        timestamp = structlog.processors.TimeStamper(fmt="%Y-%m-%d %H:%M:%S", utc=False)
        output = [
            structlog.dev.ConsoleRenderer(
                colors=stream is not None and stream.isatty(),  # stderr is None under pythonw
                # The default prints local variables when rich is installed: they may be secret.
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
