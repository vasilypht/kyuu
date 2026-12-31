"""The message that travels through a backend, and its wire format.

The format is versioned JSON. Workers of two releases run side by side during a deploy, so a
worker must recognize a version it does not know instead of misreading it.
"""

import json
import time
import uuid
from dataclasses import dataclass, field
from typing import cast

from .errors import SerializationError

type JSONValue = str | int | float | bool | list[JSONValue] | dict[str, JSONValue] | None

FORMAT_VERSION = 1


@dataclass(slots=True)
class Message:
    """One request to run a task.

    Attributes
    ----------
    task : str
        Full task name, with the prefixes of its routers.
    queue : str
        Full queue name.
    args : list[JSONValue]
        Positional arguments, already encoded.
    kwargs : dict[str, JSONValue]
        Keyword arguments, already encoded.
    headers : dict[str, str]
        Free-form metadata, for example a trace id. Middleware may change it while enqueueing.
    id : str
        Stays the same across all attempts.
    attempt : int
        Number of the attempt this message asks for, from 1.
    enqueued_at : float
        Unix time of the first enqueueing, by the clock of the sender.
    parent : str | None
        Id of the task that has created this one.
    keep_result : bool
        Whether to record the outcome under the id. True for spawned subtasks.
    result_ttl : float | None
        Seconds to keep the outcome after the task finishes. None means forever.
    """

    task: str
    queue: str
    args: list[JSONValue] = field(default_factory=list)
    kwargs: dict[str, JSONValue] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    attempt: int = 1
    enqueued_at: float = field(default_factory=time.time)
    parent: str | None = None
    keep_result: bool = False
    result_ttl: float | None = None

    def dumps(self) -> str:
        """Encode the message for a backend.

        Returns
        -------
        str
            Compact JSON.

        Raises
        ------
        SerializationError
            If a value has no JSON form, including NaN and infinity, which JSON lacks.
        """
        body: dict[str, object] = {
            "v": FORMAT_VERSION,
            "id": self.id,
            "task": self.task,
            "queue": self.queue,
            "args": self.args,
            "kwargs": self.kwargs,
            "headers": self.headers,
            "attempt": self.attempt,
            "enqueued_at": self.enqueued_at,
        }
        if self.parent is not None:
            body["parent"] = self.parent
        if self.keep_result:
            body |= {"keep_result": True, "result_ttl": self.result_ttl}
        try:
            return json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise SerializationError(f"arguments of task {self.task!r} are not JSON-serializable: {exc}") from exc

    @classmethod
    def loads(cls, payload: str) -> "Message":
        """Decode what :meth:`dumps` produced.

        Parameters
        ----------
        payload : str
            Text received from a backend.

        Returns
        -------
        Message
            The message with its fields checked. Arguments stay encoded.

        Raises
        ------
        SerializationError
            If the text is not a message or has an unknown format version.
        """
        try:
            body: object = json.loads(payload)
        except ValueError as exc:
            raise SerializationError(f"malformed message: {exc}") from exc
        if not isinstance(body, dict):
            raise SerializationError(f"malformed message: expected an object, got {type(body).__name__}")
        fields = cast("dict[str, object]", body)  # JSON object keys are always strings
        if fields.get("v") != FORMAT_VERSION:
            raise SerializationError(f"unsupported message format version: {fields.get('v')!r}")
        return cls(
            task=_field(fields, "task", str),
            queue=_field(fields, "queue", str),
            args=_field(fields, "args", list),
            kwargs=_field(fields, "kwargs", dict),
            headers=_field(fields, "headers", dict),
            id=_field(fields, "id", str),
            attempt=_field(fields, "attempt", int),
            enqueued_at=float(_field(fields, "enqueued_at", (int, float))),
            # Left out of the messages that do not need them.
            parent=_field(fields, "parent", str) if "parent" in fields else None,
            keep_result=fields.get("keep_result") is True,
            result_ttl=None if fields.get("result_ttl") is None else float(_field(fields, "result_ttl", (int, float))),
        )


def _field[T](fields: dict[str, object], name: str, kind: type[T] | tuple[type[T], ...]) -> T:
    """Take one field of a decoded message and check its type.

    Parameters
    ----------
    fields : dict[str, object]
        The decoded message.
    name : str
        Field to take.
    kind : type[T] | tuple[type[T], ...]
        Expected type or types.

    Returns
    -------
    T
        The value.

    Raises
    ------
    SerializationError
        If the field is missing or has another type.
    """
    value = fields.get(name)
    if not isinstance(value, kind):
        raise SerializationError(f"malformed message: field {name!r} is {value!r}")
    return value
