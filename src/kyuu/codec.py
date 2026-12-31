"""Converts task arguments to JSON values and back, guided by the annotations of the task.

The wire format stays plain JSON without type tags. That makes some calls ambiguous, so every
call is decoded once while enqueueing: a value that would arrive different is an error there.
"""

import base64
import dataclasses
import datetime as dt
import decimal
import enum
import functools
import inspect
import json
import math
import types
import typing
import uuid
from collections import abc
from collections.abc import Callable, Mapping, Sequence
from typing import cast

from .errors import SerializationError
from .message import JSONValue

# Typed as objects, or pyright would narrow an annotation compared with them to `type`.
# Annotations that all restore a list, a set or a dict.
_UNIONS: frozenset[object] = frozenset({typing.Union, types.UnionType})
_LISTS: frozenset[object] = frozenset({list, abc.Sequence, abc.MutableSequence, abc.Iterable, abc.Collection})
_SETS: frozenset[object] = frozenset({set, abc.Set, abc.MutableSet})
_DICTS: frozenset[object] = frozenset({dict, abc.Mapping, abc.MutableMapping})

# Types that travel as strings, with the function that reads them back.
_FROM_STRING: dict[object, Callable[[str], object]] = {
    dt.datetime: dt.datetime.fromisoformat,
    dt.date: dt.date.fromisoformat,
    dt.time: dt.time.fromisoformat,
    uuid.UUID: uuid.UUID,
    decimal.Decimal: decimal.Decimal,
    bytes: functools.partial(base64.b64decode, validate=True),
}


class _Model(typing.Protocol):
    """The part of a Pydantic v2 model that kyuu uses, without importing pydantic."""

    def model_dump(self, *, mode: str, by_alias: bool) -> JSONValue:
        """Convert the model to plain values.

        Parameters
        ----------
        mode : str
            ``"json"`` for JSON types only.
        by_alias : bool
            Use the aliases of the fields, which validation expects.

        Returns
        -------
        JSONValue
            The model as JSON.
        """
        ...

    @classmethod
    def model_validate_json(cls, json_data: str) -> object:
        """Validate a JSON document.

        Parameters
        ----------
        json_data : str
            The document.

        Returns
        -------
        object
            An instance of the model.
        """
        ...


def _is_model(cls: type) -> typing.TypeGuard[type[_Model]]:
    """Recognize Pydantic v2 models by their methods.

    Parameters
    ----------
    cls : type
        Class to check.

    Returns
    -------
    typing.TypeGuard[type[_Model]]
        True for a model class.
    """
    return hasattr(cls, "model_validate_json") and hasattr(cls, "model_dump")


def encode(value: object) -> JSONValue:
    """Convert a value to JSON types.

    Parameters
    ----------
    value : object
        Value of a supported type, containers included.

    Returns
    -------
    JSONValue
        The value without any mark of its original type.

    Raises
    ------
    SerializationError
        If the type is not supported.
    """
    if isinstance(value, enum.Enum):
        return encode(value.value)
    if isinstance(value, float) and not math.isfinite(value):
        raise SerializationError(f"{value} does not exist in JSON")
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
        return cast("_Model", value).model_dump(mode="json", by_alias=True)
    if isinstance(value, dict):
        return {_encode_key(key): encode(item) for key, item in cast("dict[object, object]", value).items()}
    # Not any tuple: a named one would lose its names without a warning.
    if isinstance(value, list | set | frozenset) or type(value) is tuple:
        return [encode(item) for item in cast("abc.Iterable[object]", value)]
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: encode(getattr(value, f.name)) for f in dataclasses.fields(value) if f.init}
    raise SerializationError(f"{type(value).__name__} is not supported")


def _encode_key(key: object) -> str:
    """Convert a dictionary key to the only type JSON has for keys.

    Parameters
    ----------
    key : object
        A string, an integer, or anything that :func:`encode` turns into one.

    Returns
    -------
    str
        The key.

    Raises
    ------
    SerializationError
        If the key has no unambiguous text form.
    """
    encoded = encode(key)
    if isinstance(encoded, str):
        return encoded
    if type(encoded) is int:  # not bool
        return str(encoded)
    raise SerializationError(f"{type(key).__name__} cannot be a dictionary key")


def _unwrap(hint: object) -> object:
    """Strip aliases, ``NewType`` and ``Annotated`` from an annotation.

    Parameters
    ----------
    hint : object
        Annotation.

    Returns
    -------
    object
        The type underneath.
    """
    while True:
        if isinstance(hint, typing.NewType):
            hint = hint.__supertype__
        elif isinstance(hint, typing.TypeAliasType):
            hint = cast("object", hint.__value__)
        elif typing.get_origin(hint) is typing.Annotated:
            hint = typing.get_args(hint)[0]
        else:
            return hint


def decode(hint: object, value: JSONValue) -> object:
    """Restore a value from JSON types.

    Parameters
    ----------
    hint : object
        Annotation the value has to match. An unknown one, such as ``object``, leaves the value
        as it is, and so do plain JSON types: this is a conversion, not a validation.
    value : JSONValue
        What :func:`encode` returned.

    Returns
    -------
    object
        The restored value.

    Raises
    ------
    ValueError
        If the value has the right JSON type but wrong contents.
    TypeError
        If the value has a wrong JSON type.
    """
    hint = _unwrap(hint)
    origin: object = typing.get_origin(hint) or hint
    params: tuple[object, ...] = typing.get_args(hint)

    if origin in _UNIONS:
        return _decode_union(params, value)
    if origin in _FROM_STRING:
        return _decode_string(origin, value)
    if origin is dt.timedelta:
        if not isinstance(value, int | float):
            raise TypeError(f"expected seconds, got {value!r}")
        return dt.timedelta(seconds=value)
    if origin in _LISTS:
        return _decode_items(params, value)
    if origin in _SETS:
        return set(_decode_items(params, value))
    if origin is frozenset:
        return frozenset(_decode_items(params, value))
    if origin is tuple:
        if not params or (len(params) == 2 and params[1] is ...):
            return tuple(_decode_items(params, value))
        return tuple(decode(param, item) for param, item in zip(params, _expect_list(value), strict=True))
    if origin in _DICTS:
        key_hint, item_hint = params or (object, object)
        return {_decode_key(key_hint, key): decode(item_hint, item) for key, item in _expect_dict(value).items()}
    return _decode_class(origin, value) if isinstance(origin, type) else value


def _decode_class(cls: type, value: JSONValue) -> object:
    """Restore an instance of a class that is not a built-in container.

    Parameters
    ----------
    cls : type
        Enum, Pydantic model, dataclass, ``TypedDict``, or any other class.
    value : JSONValue
        Encoded value.

    Returns
    -------
    object
        The instance, or the value itself for a class kyuu does not know.

    Raises
    ------
    ValueError
        If the value does not fit the class.
    """
    if issubclass(cls, enum.Enum):
        for member in cls:
            if encode(member) == value:
                return member
        raise ValueError(f"{value!r} is not a valid {cls.__name__}")
    if _is_model(cls):
        # Through JSON text, so that strict models accept dates and the like.
        return cls.model_validate_json(json.dumps(value))
    if typing.is_typeddict(cls) or dataclasses.is_dataclass(cls):
        hints: dict[str, object] = typing.get_type_hints(cls)
        fields = {name: decode(hints.get(name, object), item) for name, item in _expect_dict(value).items()}
        return cls(**fields)
    return value


def _decode_string(origin: object, value: JSONValue) -> object:
    """Restore a type from ``_FROM_STRING``.

    Parameters
    ----------
    origin : object
        Key of ``_FROM_STRING``.
    value : JSONValue
        Encoded value.

    Returns
    -------
    object
        The restored value.

    Raises
    ------
    ValueError
        If the text cannot be parsed.
    TypeError
        If the value is not a string.
    """
    if origin is decimal.Decimal and type(value) is int:
        return decimal.Decimal(value)
    if not isinstance(value, str):
        raise TypeError(f"expected a string, got {value!r}")
    try:
        return _FROM_STRING[origin](value)
    except decimal.InvalidOperation:  # not a ValueError, unlike the errors of other types
        raise ValueError(f"invalid decimal {value!r}") from None


def _decode_items(params: tuple[object, ...], value: JSONValue) -> list[object]:
    """Restore the items of a container with one item type.

    Parameters
    ----------
    params : tuple[object, ...]
        Parameters of the annotation. Only the first one matters; none means any items.
    value : JSONValue
        Encoded container.

    Returns
    -------
    list[object]
        Items in their order.
    """
    hint = params[0] if params else object
    return [decode(hint, item) for item in _expect_list(value)]


def _expect_list(value: JSONValue) -> list[JSONValue]:
    """Check that a value is a JSON array.

    Parameters
    ----------
    value : JSONValue
        Encoded value.

    Returns
    -------
    list[JSONValue]
        The same value.

    Raises
    ------
    TypeError
        If it is something else.
    """
    if not isinstance(value, list):
        raise TypeError(f"expected a JSON array, got {value!r}")
    return value


def _expect_dict(value: JSONValue) -> dict[str, JSONValue]:
    """Check that a value is a JSON object.

    Parameters
    ----------
    value : JSONValue
        Encoded value.

    Returns
    -------
    dict[str, JSONValue]
        The same value.

    Raises
    ------
    TypeError
        If it is something else.
    """
    if not isinstance(value, dict):
        raise TypeError(f"expected a JSON object, got {value!r}")
    return value


def _decode_key(hint: object, key: str) -> object:
    """Restore a dictionary key.

    Parameters
    ----------
    hint : object
        Annotation of the keys.
    key : str
        Encoded key.

    Returns
    -------
    object
        The key.
    """
    return int(key) if hint is int else decode(hint, key)


def _decode_union(params: tuple[object, ...], value: JSONValue) -> object:
    """Restore a value by the first member of a union that accepts it.

    Plain JSON types accept anything of their kind, so the pickier members go first: in
    ``str | date`` a date is tried before the string is taken as it is.

    Parameters
    ----------
    params : tuple[object, ...]
        Members of the union.
    value : JSONValue
        Encoded value.

    Returns
    -------
    object
        The restored value.

    Raises
    ------
    ValueError
        If no member accepts it.
    """
    if value is None and type(None) in params:
        return None
    plain = {str, int, float, bool, object, typing.Any}
    errors: list[str] = []
    for hint in params:
        if hint in plain or hint is type(None):
            continue
        try:
            return decode(hint, value)
        except (ValueError, TypeError) as exc:
            errors.append(str(exc))
    if any(param in plain for param in params):
        return value
    raise ValueError("; ".join(errors) or f"unexpected {value!r}")


def _same(sent: object, received: object) -> bool:
    """Compare two values, forgiving a tuple that arrives as a list.

    Parameters
    ----------
    sent : object
        Value passed to ``enqueue``.
    received : object
        What the task would get.

    Returns
    -------
    bool
        True if they are equal, at any depth of lists, tuples and dictionaries.
    """
    if isinstance(sent, list | tuple) and isinstance(received, list | tuple):
        left, right = cast("Sequence[object]", sent), cast("Sequence[object]", received)
        return len(left) == len(right) and all(map(_same, left, right))
    if isinstance(sent, dict) and isinstance(received, dict):
        ours, theirs = cast("dict[object, object]", sent), cast("dict[object, object]", received)
        return ours.keys() == theirs.keys() and all(_same(item, theirs[key]) for key, item in ours.items())
    return bool(sent == received)


def _resolve_hints(fn: Callable[..., object], signature: inspect.Signature) -> dict[str, object]:
    """Evaluate the annotations of a function.

    Parameters
    ----------
    fn : Callable[..., object]
        The function.
    signature : inspect.Signature
        Its parameters.

    Returns
    -------
    dict[str, object]
        Annotations by parameter name. Without the ones that cannot be evaluated, for example
        because their names are imported only under ``TYPE_CHECKING``.
    """
    try:
        return typing.get_type_hints(fn, include_extras=True)
    except Exception:  # an annotation may raise anything; keep the ones that do work
        found: dict[str, object] = {}
        declared: dict[str, object] = {name: p.annotation for name, p in signature.parameters.items()}
        declared["return"] = signature.return_annotation
        for name, hint in declared.items():
            if isinstance(hint, str):
                try:
                    # The source of the task itself, never text from a message.
                    hint = cast("object", eval(hint, getattr(fn, "__globals__", {})))
                except Exception:
                    continue
            if hint is not inspect.Parameter.empty:
                found[name] = hint
        return found


@dataclasses.dataclass(frozen=True, slots=True)
class _Plan:
    """Annotations of a function, arranged for looking them up by argument.

    Attributes
    ----------
    positional : list[tuple[str, object]]
        Name and annotation of parameters that can be passed by position.
    rest : tuple[str, object]
        The same for ``*args``.
    named : dict[str, object]
        Annotations by name.
    extra : object
        Annotation of ``**kwargs``.
    result : object
        Annotation of the returned value.
    """

    positional: list[tuple[str, object]]
    rest: tuple[str, object]
    named: dict[str, object]
    extra: object
    result: object


class Codec:
    """Encodes and decodes the arguments of one function.

    Parameters
    ----------
    fn : Callable[..., object]
        The function. Its annotations are evaluated on first use, when the names defined below
        it exist already.
    signature : inspect.Signature
        Its parameters, without the context.
    """

    def __init__(self, fn: Callable[..., object], signature: inspect.Signature) -> None:
        super().__init__()
        self._fn: Callable[..., object] = fn
        self._signature: inspect.Signature = signature

    @functools.cached_property
    def _plan(self) -> _Plan:
        """Arrange the annotations of the function.

        Returns
        -------
        _Plan
            Evaluated once.
        """
        hints = _resolve_hints(self._fn, self._signature)
        positional: list[tuple[str, object]] = []
        rest: tuple[str, object] = ("args", object)
        named: dict[str, object] = {}
        extra: object = object
        for name, parameter in self._signature.parameters.items():
            hint = hints.get(name, object)
            if parameter.kind is parameter.VAR_POSITIONAL:
                rest = (name, hint)
            elif parameter.kind is parameter.VAR_KEYWORD:
                extra = hint
            else:
                named[name] = hint
                if parameter.kind is not parameter.KEYWORD_ONLY:
                    positional.append((name, hint))
        return _Plan(positional, rest, named, extra, hints.get("return", object))

    def _slot(self, index: int) -> tuple[str, object]:
        """Describe the parameter of a positional argument.

        Parameters
        ----------
        index : int
            Position of the argument.

        Returns
        -------
        tuple[str, object]
            Text for error messages, and the annotation.
        """
        positional = self._plan.positional
        name, hint = positional[index] if index < len(positional) else self._plan.rest
        return _argument(name), hint

    def dump(
        self, args: Sequence[object], kwargs: Mapping[str, object]
    ) -> tuple[list[JSONValue], dict[str, JSONValue]]:
        """Encode arguments and make sure that they survive the way to the worker.

        Parameters
        ----------
        args : Sequence[object]
            Positional arguments that fit the signature.
        kwargs : Mapping[str, object]
            Keyword arguments that fit the signature.

        Returns
        -------
        tuple[list[JSONValue], dict[str, JSONValue]]
            Encoded arguments.

        Raises
        ------
        SerializationError
            If a value is not supported or would arrive changed.
        """
        plan = self._plan
        return (
            [_dump(*self._slot(index), value) for index, value in enumerate(args)],
            {name: _dump(_argument(name), plan.named.get(name, plan.extra), value) for name, value in kwargs.items()},
        )

    def load(
        self, args: Sequence[JSONValue], kwargs: Mapping[str, JSONValue]
    ) -> tuple[list[object], dict[str, object]]:
        """Decode arguments in the worker.

        Parameters
        ----------
        args : Sequence[JSONValue]
            Encoded positional arguments.
        kwargs : Mapping[str, JSONValue]
            Encoded keyword arguments.

        Returns
        -------
        tuple[list[object], dict[str, object]]
            Values for the call.

        Raises
        ------
        SerializationError
            If a value does not fit its annotation, for example after the signature changed.
        """
        plan = self._plan
        return (
            [_load(*self._slot(index), value) for index, value in enumerate(args)],
            {name: _load(_argument(name), plan.named.get(name, plan.extra), value) for name, value in kwargs.items()},
        )

    def dump_result(self, value: object) -> str:
        """Encode what the function has returned.

        Parameters
        ----------
        value : object
            The returned value.

        Returns
        -------
        str
            JSON text.

        Raises
        ------
        SerializationError
            If the value is not supported or would arrive changed.
        """
        return json.dumps(_dump("result", self._plan.result, value), ensure_ascii=False, separators=(",", ":"))

    def load_result(self, payload: str) -> object:
        """Decode a result in the process that waits for it.

        Parameters
        ----------
        payload : str
            What :meth:`dump_result` returned.

        Returns
        -------
        object
            The value.

        Raises
        ------
        SerializationError
            If it does not fit the return annotation.
        """
        return _load("result", self._plan.result, cast("JSONValue", json.loads(payload)))


def _argument(name: str) -> str:
    """Describe an argument in an error message.

    Parameters
    ----------
    name : str
        Parameter name.

    Returns
    -------
    str
        For example ``argument 'url'``.
    """
    return f"argument {name!r}"


def _dump(what: str, hint: object, value: object) -> JSONValue:
    """Encode a value and check that it decodes to the same value.

    Parameters
    ----------
    what : str
        What is converted, used only in error messages.
    hint : object
        Its annotation.
    value : object
        The value.

    Returns
    -------
    JSONValue
        The encoded value.

    Raises
    ------
    SerializationError
        If the value is not supported or would arrive changed.
    """
    try:
        encoded = encode(value)
    except SerializationError as exc:
        raise SerializationError(f"{what}: {exc}") from None
    received = _load(what, hint, encoded)
    if not _same(value, received):
        raise SerializationError(
            f"{what}: {value!r} would arrive in the worker as {received!r}; " + "make the annotation match the value"
        )
    return encoded


def _load(what: str, hint: object, value: JSONValue) -> object:
    """Decode a value.

    Parameters
    ----------
    what : str
        What is converted, used only in error messages.
    hint : object
        Its annotation.
    value : JSONValue
        The encoded value.

    Returns
    -------
    object
        The restored value.

    Raises
    ------
    SerializationError
        If the value does not fit the annotation.
    """
    try:
        return decode(hint, value)
    except (ValueError, TypeError) as exc:
        raise SerializationError(f"{what} does not fit {hint!r}: {exc}") from exc
