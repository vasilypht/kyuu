from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .errors import SerializationError

FORMAT_VERSION = 1


@dataclass(slots=True)
class Message:
    """What travels through a backend. The wire format is versioned JSON."""

    task: str
    queue: str
    args: list[Any] = field(default_factory=list)
    kwargs: dict[str, Any] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    attempt: int = 1
    enqueued_at: float = field(default_factory=time.time)

    def dumps(self) -> str:
        body = {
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
        try:
            return json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise SerializationError(
                f"arguments of task {self.task!r} are not JSON-serializable: {exc}"
            ) from exc

    @classmethod
    def loads(cls, payload: str) -> Message:
        try:
            body = json.loads(payload)
            version = body["v"]
            if version != FORMAT_VERSION:
                raise SerializationError(f"unsupported message format version: {version!r}")
            return cls(
                task=body["task"],
                queue=body["queue"],
                args=body["args"],
                kwargs=body["kwargs"],
                headers=body["headers"],
                id=body["id"],
                attempt=body["attempt"],
                enqueued_at=body["enqueued_at"],
            )
        except (ValueError, KeyError, TypeError) as exc:
            raise SerializationError(f"malformed message: {exc!r}") from exc
