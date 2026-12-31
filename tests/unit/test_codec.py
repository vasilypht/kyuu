import datetime as dt
import enum
import inspect
import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import TYPE_CHECKING, Annotated, Any, Literal, NamedTuple, NewType, TypedDict

import pytest
from pydantic import BaseModel, ConfigDict, Field

from kyuu import App, Message, SerializationError
from kyuu.codec import Codec

if TYPE_CHECKING:
    from nowhere import Missing  # type: ignore[import-not-found]

DAY = dt.date(2026, 12, 31)
NOW = dt.datetime(2026, 12, 31, 15, 4, 5, 678, tzinfo=dt.UTC)
ID = uuid.UUID(int=7)
UserId = NewType("UserId", uuid.UUID)


class Color(enum.StrEnum):
    RED = "red"


class Pair(enum.Enum):
    A = (1, 2)


class Point(NamedTuple):
    x: int


class Options(TypedDict, total=False):
    since: dt.date


@dataclass
class Node:
    day: dt.date
    children: list["Node"] = field(default_factory=list)
    total: int = field(init=False, default=0)


class Model(BaseModel):
    model_config = ConfigDict(strict=True)
    day: dt.date = Field(alias="theDay")
    price: Decimal


def roundtrip(hint: Any, value: Any) -> Any:
    def f(x: Any) -> None: ...

    f.__annotations__["x"] = hint
    codec = Codec(f, inspect.signature(f))
    args, kwargs = codec.dump([value], {})
    return codec.load(*json.loads(json.dumps([args, kwargs])))[0][0]


@pytest.mark.parametrize(
    ("hint", "value"),
    [
        (Any, {"a": [1, 2.5, None, True, "x"]}),
        (dt.date, DAY),
        (dt.datetime, NOW),
        (dt.time, dt.time(1, 2)),
        (dt.timedelta, dt.timedelta(days=3, microseconds=1)),
        (uuid.UUID, ID),
        (UserId, ID),
        (Decimal, Decimal("0.10")),
        (bytes, b"\x00\xff"),
        (Color, Color.RED),
        (Pair, Pair.A),
        (Annotated[dt.date, "doc"], DAY),
        (dt.date | None, DAY),
        (dt.date | None, None),
        (str | dt.date, "hello"),
        (str | dt.date, DAY),
        (int | str, 5),
        (Literal["a", "b"], "a"),
        (list[dt.date], [DAY]),
        (Sequence[dt.date], [DAY]),
        (set[Color], {Color.RED}),
        (frozenset[int], frozenset({1})),
        (tuple[int, dt.date], (1, DAY)),
        (tuple[int, ...], (1, 2, 3)),
        (dict[uuid.UUID, dt.date], {ID: DAY}),
        (dict[int, int], {1: 2}),
        (Options, {"since": DAY}),
        (Node, Node(DAY, [Node(DAY)])),
        (Model, Model(theDay=DAY, price=Decimal("1.5"))),
        (list[Model], [Model(theDay=DAY, price=Decimal("1.5"))]),
    ],
)
def test_roundtrip(hint: Any, value: Any) -> None:
    result = roundtrip(hint, value)
    assert result == value
    assert type(result) is type(value)


def test_tuple_without_annotation_becomes_a_list() -> None:
    assert roundtrip(Any, (1, (2,))) == [1, [2]]
    assert roundtrip(Sequence[dt.date], (DAY,)) == [DAY]


@pytest.mark.parametrize(
    ("hint", "value"),
    [
        (Any, DAY),
        (Any, {1: 2}),
        (Any, Node(DAY)),
        (str | dt.date, "2026-12-31"),  # would silently turn into a date
        (dt.date, "2026-12-31"),
        (dt.date, 5),
        (list[int], {1}),
        (Any, object()),
        (Any, Point(1)),
        (Any, {(1, 2): 3}),
        (Model, {"day": "x"}),
        (Any, float("nan")),
    ],
)
def test_values_that_would_change_are_refused(hint: Any, value: Any) -> None:
    app = App("memory://")

    def f(x: int) -> None: ...  # replaced below

    f.__annotations__["x"] = hint
    with pytest.raises(SerializationError):
        _ = app.task(f).enqueue_sync(value)


async def test_through_a_worker() -> None:
    app = App("memory://")
    seen: list[Any] = []

    @app.task
    async def f(a: dt.date, missing: "Missing", *rest: uuid.UUID, k: Decimal, **extra: Color) -> None:
        seen.append((a, missing, rest, k, extra))

    _ = await f.enqueue(DAY, 1, ID, ID, k=Decimal("1.0"), z=Color.RED)
    await app.run_worker(burst=True)
    assert seen == [(DAY, 1, (ID, ID), Decimal("1.0"), {"z": Color.RED})]
    assert isinstance(seen[0][4]["z"], Color)


async def test_old_message_that_no_longer_fits_is_buried_at_once() -> None:
    app = App("memory://")

    @app.task
    async def f(day: dt.date) -> None: ...

    message = Message(task="f", queue="default", args=["yesterday"])
    await app.backend.enqueue("default", message.dumps())
    await app.run_worker(burst=True)
    [letter] = await app.backend.dead_letters("default")
    assert "argument 'day' does not fit" in letter.error
    assert Message.loads(letter.payload).attempt == 1
