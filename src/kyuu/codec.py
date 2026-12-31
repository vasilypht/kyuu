"""Converts task arguments to JSON values and back, guided by the annotations of the task.

The wire format stays plain JSON without type tags. That makes some calls ambiguous, so every
call is decoded once while enqueueing: a value that would arrive different is an error there.
"""

from __future__ import annotations

import base64
import dataclasses
import datetime as dt
import decimal
import enum
import functools
import inspect
import json
import types
import typing
import uuid
from collections import abc
from collections.abc import Callable
from typing import Any

from .errors import SerializationError

_LISTS = (list, abc.Sequence, abc.MutableSequence, abc.Iterable, abc.Collection)
_SETS = (set, abc.Set, abc.MutableSet)
_DICTS = (dict, abc.Mapping, abc.MutableMapping)

_FROM_STRING: dict[Any, Callable[[str], Any]] = {
    dt.datetime: dt.datetime.fromisoformat,
    dt.date: dt.date.fromisoformat,
    dt.time: dt.time.fromisoformat,
    uuid.UUID: uuid.UUID,
    decimal.Decimal: decimal.Decimal,
    bytes: functools.partial(base64.b64decode, validate=True),
}


def _is_model(cls: Any) -> bool:
    """Pydantic v2 models, recognized without importing pydantic."""
    return isinstance(cls, type) and hasattr(cls, "model_validate_json")


def encode(value: Any) -> Any:
    if isinstance(value, enum.Enum):
        return encode(value.value)
    if value is None or isinstance(value, str | int | float):
        return value
    if isinstance(value, dt.date | dt.time):  # a datetime is a date
        return value.isoformat()
    if isinstance(value, uuid.UUID | decimal.Decimal):
        return str(value)
    if isinstance(value, dt.timedelta):
        return value.total_seconds()
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    if _is_model(type(value)):
        return value.model_dump(mode="json", by_alias=True)
    if isinstance(value, dict):
        return {_encode_key(k): encode(v) for k, v in value.items()}
    if isinstance(value, list | set | frozenset) or type(value) is tuple:
        return [encode(v) for v in value]
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: encode(getattr(value, f.name)) for f in dataclasses.fields(value) if f.init}
    raise SerializationError(f"{type(value).__name__} is not supported")


def _encode_key(key: Any) -> str:
    encoded = encode(key)
    if isinstance(encoded, str):
        return encoded
    if type(encoded) is int:
        return str(encoded)
    raise SerializationError(f"{type(key).__name__} cannot be a dictionary key")


def decode(hint: Any, value: Any) -> Any:
    """Raises ValueError, TypeError or KeyError when the value does not fit."""
    while True:
        if isinstance(hint, typing.NewType):
            hint = hint.__supertype__
        elif isinstance(hint, typing.TypeAliasType if hasattr(typing, "TypeAliasType") else ()):
            hint = hint.__value__
        elif typing.get_origin(hint) is typing.Annotated:
            hint = typing.get_args(hint)[0]
        else:
            break
    origin, params = typing.get_origin(hint) or hint, typing.get_args(hint)

    if origin in (typing.Union, types.UnionType):
        return _decode_union(params, value)
    if origin in _FROM_STRING:
        if origin is decimal.Decimal and type(value) is int:
            return decimal.Decimal(value)
        if not isinstance(value, str):
            raise TypeError(f"expected a string, got {value!r}")
        try:
            return _FROM_STRING[origin](value)
        except decimal.InvalidOperation:
            raise ValueError(f"invalid decimal {value!r}") from None
    if origin is dt.timedelta:
        return dt.timedelta(seconds=value)
    if origin in _LISTS:
        return [decode(params[0] if params else Any, v) for v in _expect(list, value)]
    if origin in _SETS or origin is frozenset:
        items = [decode(params[0] if params else Any, v) for v in _expect(list, value)]
        return frozenset(items) if origin is frozenset else set(items)
    if origin is tuple:
        items = _expect(list, value)
        if not params:
            return tuple(items)
        if len(params) == 2 and params[1] is ...:
            return tuple(decode(params[0], v) for v in items)
        return tuple(decode(p, v) for p, v in zip(params, items, strict=True))
    if typing.is_typeddict(origin):
        hints = typing.get_type_hints(origin)
        return {k: decode(hints.get(k, Any), v) for k, v in _expect(dict, value).items()}
    if origin in _DICTS:
        key, item = params if params else (Any, Any)
        return {_decode_key(key, k): decode(item, v) for k, v in _expect(dict, value).items()}
    if isinstance(origin, type):
        if issubclass(origin, enum.Enum):
            for member in origin:
                if encode(member) == value:
                    return member
            raise ValueError(f"{value!r} is not a valid {origin.__name__}")
        if _is_model(origin):
            # Through JSON, so that strict models accept dates and the like.
            return origin.model_validate_json(json.dumps(value))  # type: ignore[attr-defined]
        if dataclasses.is_dataclass(origin):
            hints = typing.get_type_hints(origin)
            fields = _expect(dict, value)
            return origin(**{k: decode(hints.get(k, Any), v) for k, v in fields.items()})
    return value


def _expect(kind: Any, value: Any) -> Any:
    if not isinstance(value, kind):
        raise TypeError(f"expected a JSON {kind.__name__}, got {value!r}")
    return value


def _decode_key(hint: Any, key: str) -> Any:
    return int(key) if hint is int else decode(hint, key)


def _decode_union(params: tuple[Any, ...], value: Any) -> Any:
    if value is None and type(None) in params:
        return None
    # Plain types fit any JSON value of their kind, so the pickier ones go first.
    plain = {str, int, float, bool, Any}
    errors = []
    for hint in [p for p in params if p not in plain and p is not type(None)]:
        try:
            return decode(hint, value)
        except (ValueError, TypeError, KeyError) as exc:
            errors.append(str(exc))
    if any(p in plain for p in params):
        return value
    raise ValueError("; ".join(errors) or f"unexpected {value!r}")


def _same(a: Any, b: Any) -> bool:
    """Equality that forgives a tuple arriving as a list, at any depth of plain containers."""
    if isinstance(a, list | tuple) and isinstance(b, list | tuple):
        return len(a) == len(b) and all(map(_same, a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_same(v, b[k]) for k, v in a.items())
    return bool(a == b) or (a != a and b != b)


def _hints(fn: Callable[..., Any], signature: inspect.Signature) -> dict[str, Any]:
    try:
        return typing.get_type_hints(fn, include_extras=True)
    except Exception:  # some names exist only for the type checker: resolve what we can
        found = {}
        for name, parameter in signature.parameters.items():
            hint = parameter.annotation
            if isinstance(hint, str):
                try:
                    hint = eval(hint, getattr(fn, "__globals__", {}))
                except Exception:
                    continue
            if hint is not inspect.Parameter.empty:
                found[name] = hint
        return found


class Codec:
    """Encodes and decodes the arguments of one function."""

    def __init__(self, fn: Callable[..., Any], signature: inspect.Signature) -> None:
        self._fn = fn
        self._signature = signature

    @functools.cached_property
    def _plan(self) -> tuple[list[tuple[str, Any]], tuple[str, Any], dict[str, Any], Any]:
        # Resolved on first use, when names defined below the task exist already.
        hints = _hints(self._fn, self._signature)
        positional: list[tuple[str, Any]] = []
        rest: tuple[str, Any] = ("args", Any)
        named: dict[str, Any] = {}
        extra: Any = Any
        for name, p in self._signature.parameters.items():
            hint = hints.get(name, Any)
            if p.kind is p.VAR_POSITIONAL:
                rest = (name, hint)
            elif p.kind is p.VAR_KEYWORD:
                extra = hint
            else:
                named[name] = hint
                if p.kind is not p.KEYWORD_ONLY:
                    positional.append((name, hint))
        return positional, rest, named, extra

    def _slots(self, args: typing.Sequence[Any]) -> list[tuple[str, Any]]:
        positional, rest, _, _ = self._plan
        return [positional[i] if i < len(positional) else rest for i in range(len(args))]

    def dump(
        self, args: typing.Sequence[Any], kwargs: dict[str, Any]
    ) -> tuple[list[Any], dict[str, Any]]:
        _, _, named, extra = self._plan
        return (
            [_dump(n, h, v) for (n, h), v in zip(self._slots(args), args, strict=True)],
            {n: _dump(n, named.get(n, extra), v) for n, v in kwargs.items()},
        )

    def load(
        self, args: typing.Sequence[Any], kwargs: dict[str, Any]
    ) -> tuple[list[Any], dict[str, Any]]:
        _, _, named, extra = self._plan
        return (
            [_load(n, h, v) for (n, h), v in zip(self._slots(args), args, strict=True)],
            {n: _load(n, named.get(n, extra), v) for n, v in kwargs.items()},
        )


def _dump(name: str, hint: Any, value: Any) -> Any:
    try:
        encoded = encode(value)
    except SerializationError as exc:
        raise SerializationError(f"argument {name!r}: {exc}") from None
    arrives = _load(name, hint, encoded)
    if not _same(value, arrives):
        raise SerializationError(
            f"argument {name!r}: {value!r} would arrive in the worker as {arrives!r}; "
            "make the annotation of the parameter match the value"
        )
    return encoded


def _load(name: str, hint: Any, value: Any) -> Any:
    try:
        return decode(hint, value)
    except (ValueError, TypeError, KeyError) as exc:
        raise SerializationError(f"argument {name!r} does not fit {hint!r}: {exc}") from exc
