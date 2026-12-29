"""Compile typed handlers: bind their parameters to parts of the record, and call them with those parts."""

import inspect
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from enum import Enum, auto
from functools import partial, reduce
from operator import methodcaller, or_
from types import FunctionType, NoneType, UnionType
from typing import Annotated, Any, Union, cast, get_args, get_origin

import anyio
import anyio.lowlevel
from confluent_kafka import Message
from typing_extensions import Sentinel

from potik.core.types import ConsumerRecord, ProducerRecord, RecordHandler
from potik.handler import Context, DecodeError, Depends, Header, Key
from potik.serde import Decoder, DecoderLoader, text_decoder, type_name
from potik.topic import Topic

# The handler as a function of the run's context, which is NO_CONTEXT for a runtime built without one.
type BindHandler = Callable[[object], RecordHandler]
# The exits of a call's dependencies that yield, in the order they entered, each with whether it is awaited.
type _Exits = list[tuple[Callable[..., Any], bool]]
# A call's values of its dependencies, and of the parts of its record, decoded once each.
type _Values = dict[object, Any]

_EMPTY = inspect.Parameter.empty
NO_CONTEXT = Sentinel("NO_CONTEXT")
_UNRESOLVED = Sentinel("UNRESOLVED")


class _Kind(Enum):
    """How a call gets a dependency's value."""

    RETURNS = auto()
    AWAITS = auto()
    YIELDS = auto()
    ASYNC_YIELDS = auto()


def _generate() -> Generator[None]:
    yield


async def _agenerate() -> AsyncGenerator[None]:
    yield


# The code of every function that `@contextmanager` or `@asynccontextmanager` returns.
_CONTEXT_MANAGER_CODES = {
    cast(FunctionType, contextmanager(_generate)).__code__,
    cast(FunctionType, asynccontextmanager(_agenerate)).__code__,
}


@dataclass(eq=False, frozen=True, slots=True)
class _Part:
    """A part of the record, which parameters that decode it alike share. Without a decoder and a decoder loader, it is raw."""

    description: str
    read: Callable[[ConsumerRecord], bytes | None]
    decode: Decoder | None
    load_decoder: DecoderLoader | None


@dataclass(eq=False, frozen=True, slots=True)
class _Dependency:
    """A dependency, compiled once for each handler that takes it, so a call's values are keyed by its identity."""

    name: str
    call: Callable[..., Any]  # A context manager factory for a dependency that yields.
    kind: _Kind
    arguments: "tuple[_Argument, ...]"


# None is the record itself.
type _Source = _Part | _Dependency | Context | None


@dataclass(frozen=True, slots=True)
class _Argument:
    """A parameter, and what a call passes to it."""

    name: str
    keyword_only: bool
    source: _Source
    null: Any = _EMPTY  # What it takes for a null part, or _EMPTY to refuse one.


@dataclass(slots=True)
class _Graph:
    """What compiling a handler collects: its dependencies, and the parts of the record that its parameters take."""

    topic: Topic[Any, Any]
    # Each compiled dependency, which is None while its own parameters compile.
    dependencies: dict[Callable[..., Any], _Dependency | None] = field(default_factory=dict)
    parts: dict[object, _Part] = field(default_factory=dict)


def compile_handler(handler: Callable[..., Awaitable[Any]], topic: Topic[Any, Any]) -> BindHandler:
    """Bind each of the handler's parameters, and its dependencies' parameters, to their sources in `topic`'s records.

    Raises:
        ValueError: If the handler is not an async function, a parameter has no source, or a dependency cannot be called.
    """
    if not callable(handler) or not (
        inspect.iscoroutinefunction(handler) or inspect.iscoroutinefunction(type(handler).__call__)
    ):
        raise ValueError("must be an async function")
    graph = _Graph(topic)
    arguments = _arguments(handler, graph)
    compiled = [dependency for dependency in graph.dependencies.values() if dependency is not None]
    if _takes_context(arguments):
        context_error = "takes Context(), so requires build_runtime(context=...)"
    elif taker := next((d for d in compiled if _takes_context(d.arguments)), None):
        context_error = f"takes Context() through dependency {taker.name}, so requires build_runtime(context=...)"
    else:
        context_error = None

    def bind(context: object) -> RecordHandler:
        """Bind the handler to the run's `context`. Raise LookupError for NO_CONTEXT if the handler or a dependency takes it."""
        if context_error is not None and context is NO_CONTEXT:
            raise LookupError(context_error)

        async def handle(record: ConsumerRecord) -> Sequence[ProducerRecord]:
            exits: _Exits = []
            error = None
            try:
                args, kwargs = await _resolve_arguments(arguments, record, context, {}, exits)
                result = await handler(*args, **kwargs)
            except BaseException as exc:
                if not exits:
                    raise
                error, _ = await _exit_dependencies(exits, exc)
                if error is exc:
                    raise
                result = None
            else:
                if exits:
                    error, ended = await _exit_dependencies(exits, None)
                    if ended:
                        result = None
            if error is not None:
                raise error  # Outside the except clause, which would replace its context with the call's exception.
            if result is None:
                return ()
            if isinstance(result, ProducerRecord):  # A tuple itself, so checked first.
                return (result,)
            return result

        return handle

    return bind


def _takes_context(arguments: tuple[_Argument, ...]) -> bool:
    return any(isinstance(argument.source, Context) for argument in arguments)


def _arguments(function: Callable[..., Any], graph: _Graph) -> tuple[_Argument, ...]:
    """Bind each of `function`'s parameters to its source, compiling the dependencies that `graph` lacks into it.

    Raises:
        ValueError: If a parameter has no source, or a dependency cannot be called.
    """
    try:
        parameters = inspect.signature(function, eval_str=True).parameters.values()
    except (TypeError, ValueError, NameError) as exc:
        raise ValueError(f"has a signature that potik cannot read: {exc}") from exc
    arguments: list[_Argument] = []
    values = []
    for parameter in parameters:
        if parameter.kind in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
            continue
        if isinstance(parameter.default, Depends):
            raise ValueError(  # noqa: TRY004 -- the router turns ValueErrors into RegistrationErrors
                f"has Depends() as the default of parameter {parameter.name!r}; "
                "annotate it as Annotated[T, Depends(dependency)] instead"
            )
        if parameter.annotation is _EMPTY:
            raise ValueError(f"must annotate parameter {parameter.name!r} with a type")
        try:
            argument = _bind(parameter, graph)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"cannot bind parameter {parameter.name!r}: {exc}") from exc
        if isinstance(argument.source, _Part) and argument.source.description == "value":
            values.append(parameter.name)
        arguments.append(argument)
    if len(values) > 1:
        raise ValueError(
            f"has parameters {', '.join(map(repr, values))} without a marker, but only the value's may lack one; "
            "mark the others, e.g. as Annotated[str, Key()]"
        )
    return tuple(arguments)


def _bind(parameter: inspect.Parameter, graph: _Graph) -> _Argument:
    """Bind the parameter to its source."""
    name, keyword_only = parameter.name, parameter.kind is inspect.Parameter.KEYWORD_ONLY
    annotation = parameter.annotation
    annotated = get_origin(annotation) is Annotated
    tp: Any = annotation.__origin__ if annotated else annotation
    metadata = annotation.__metadata__ if annotated else ()
    markers = (Key, Header, Context, Depends)
    sources = [item for item in metadata if isinstance(item, markers)]
    if len(sources) > 1:
        raise ValueError("it has more than one of Key(), Header(), Context(), and Depends()")
    marker = sources[0] if sources else None
    if marker is None and (tp is ConsumerRecord or tp is Message):
        return _Argument(name, keyword_only, None)
    if isinstance(marker, Context):
        return _Argument(name, keyword_only, marker)
    if isinstance(marker, Depends):
        return _Argument(name, keyword_only, _dependency(marker.dependency, graph))
    if rest := [item for item in metadata if not isinstance(item, markers)]:
        tp = Annotated[tp, *rest]  # Other metadata stays, so that it fails to match the topic's type.
    inner, nullable = _split_optional(tp)
    topic = graph.topic
    if isinstance(marker, Header):
        part = _header_part(marker, inner)
        # Text makes a decoder of a subclass for each parameter, so its decoders are alike if their types are.
        alike: object = marker.decoder or inner
    else:
        # A parameter takes the topic's type as declared, e.g. `str | None`, or without None, which then stands for a null key or value.
        part_name, expected, codec = (
            ("key", topic.key_type, topic._key)
            if isinstance(marker, Key)
            else ("value", topic.value_type, topic._value)
        )
        if inner is not bytes and expected not in (tp, inner):
            raise TypeError(f"topic {topic.name!r} has {part_name}s of {type_name(expected)}, not {type_name(tp)}")
        # The record's own method, not Message's, so that a record that middleware passes on, e.g. a subclass with a decrypted value, reads as it does for the handler.
        read = methodcaller(part_name)
        decoders = (None, None) if inner is bytes else (codec.decode, codec.load_decoder)
        part = _Part(part_name, read, *decoders)
        alike = part.decode
    part = graph.parts.setdefault((part.description, alike, part.load_decoder), part)
    null = parameter.default if parameter.default is not _EMPTY else None if nullable else _EMPTY
    return _Argument(name, keyword_only, part, null)


def _header_part(header: Header, tp: Any) -> _Part:
    name = header.name
    if (decode := header.decoder) is None and tp is not bytes and (decode := text_decoder(tp)) is None:
        raise TypeError(f"Text() does not decode {type_name(tp)}; pass a decoder to the Header")

    def last_value(record: ConsumerRecord) -> bytes | None:
        # Consumed headers are pairs with bytes values. The stubs allow a dict and str values too.
        return cast(bytes | None, dict(record.headers() or ()).get(name))

    return _Part(f"header {name!r}", last_value, decode, None)


def _dependency(function: Callable[..., Any], graph: _Graph) -> _Dependency:
    """Return `function` compiled as a dependency, from `graph` if it has it, which holds None while compiling it."""
    name = callable_name(function)
    try:
        hash(function)
    except TypeError:
        raise ValueError(f"dependency {name} is not hashable, but potik keys a call's values by it") from None
    dependencies = graph.dependencies
    if function in dependencies:
        if (compiled := dependencies[function]) is None:
            raise ValueError(f"dependency {name} depends on itself")
        return compiled
    kind = _Kind.RETURNS
    for test, tested in (
        (inspect.isasyncgenfunction, _Kind.ASYNC_YIELDS),
        (inspect.isgeneratorfunction, _Kind.YIELDS),
        (inspect.iscoroutinefunction, _Kind.AWAITS),
    ):
        if test(function) or test(type(function).__call__):
            kind = tested
            break
    else:
        # inspect's tests above see through partials, so this one does too.
        target = function
        while isinstance(target, partial):
            target = target.func
        codes = {getattr(target, "__code__", None), getattr(type(target).__call__, "__code__", None)}
        if codes & _CONTEXT_MANAGER_CODES:
            raise ValueError(
                f"dependency {name} is a context manager; remove its decorator, "
                "e.g. @asynccontextmanager, because potik enters dependencies that yield itself"
            )
    dependencies[function] = None
    try:
        arguments = _arguments(function, graph)
    except ValueError as exc:
        raise ValueError(f"dependency {name} {exc}") from exc
    call = function
    if kind is _Kind.YIELDS:
        call = contextmanager(function)
    elif kind is _Kind.ASYNC_YIELDS:
        call = asynccontextmanager(function)
    dependencies[function] = compiled = _Dependency(name, call, kind, arguments)
    return compiled


async def _resolve_arguments(
    arguments: tuple[_Argument, ...],
    record: ConsumerRecord,
    context: object,
    values: _Values,
    exits: _Exits,
) -> tuple[list[Any], dict[str, Any]]:
    """Return the arguments' values, calling the dependencies that `values` lacks, and adding to `exits` those that yield."""
    args: list[Any] = []
    kwargs: dict[str, Any] = {}
    for argument in arguments:
        source = argument.source
        if isinstance(source, _Part):
            if (data := source.read(record)) is None:
                value = _null(argument, source)
            elif source.decode is None and source.load_decoder is None:
                value = data  # Read anew, since a dependency may have changed the record.
            elif (value := values.get(source, _UNRESOLVED)) is _UNRESOLVED:
                # A decoder loader's failure, e.g. a registry's timeout, propagates as it is, so that `retry()` rules retry it.
                decode = source.decode if source.load_decoder is None else await source.load_decoder(data)
                value = values[source] = data if decode is None else _decode(data, decode, argument, source)
        elif isinstance(source, _Dependency):
            if (value := values.get(source, _UNRESOLVED)) is _UNRESOLVED:
                value = values[source] = await _call_dependency(source, record, context, values, exits)
        else:
            value = context if isinstance(source, Context) else record
        if argument.keyword_only:
            kwargs[argument.name] = value
        else:
            args.append(value)
    return args, kwargs


async def _call_dependency(
    dependency: _Dependency, record: ConsumerRecord, context: object, values: _Values, exits: _Exits
) -> Any:
    """Return the dependency's value, after resolving its arguments, and enter it if it yields."""
    args, kwargs = await _resolve_arguments(dependency.arguments, record, context, values, exits)
    kind = dependency.kind
    if kind is _Kind.RETURNS:
        return dependency.call(*args, **kwargs)
    if kind is _Kind.AWAITS:
        return await dependency.call(*args, **kwargs)
    manager = dependency.call(*args, **kwargs)
    if kind is _Kind.YIELDS:
        value = manager.__enter__()
        exits.append((manager.__exit__, False))
    else:
        value = await manager.__aenter__()
        exits.append((manager.__aexit__, True))
    return value


async def _exit_dependencies(exits: _Exits, exc: BaseException | None) -> tuple[BaseException | None, bool]:
    """Resume the dependencies that yield, last entered first.

    Each one sees the exception that the call, or a dependency resumed before it, raised. A dependency cannot suppress an exception, except a cancellation, which its own cancel scope caught, e.g. `anyio.move_on_after()` around `yield`. Raising that one again would leave the task with a cancellation that nothing cancelled. So the next dependencies see the last exception before it that is not a cancellation, if any. A dependency that swallows an outer cancellation, e.g. a revocation's, suppresses nothing: that scope is still cancelled, and the checkpoint raises it again.

    Returns:
        The exception that the call raises, or None, and whether a dependency's cancel scope ended the call without outputs.
    """
    error = exc
    failure = None if exc is None or _cancels(exc) else exc  # The last exception that is not a cancellation.
    ended = False
    for exit_, awaits in reversed(exits):
        details = (None, None, None) if error is None else (type(error), error, error.__traceback__)
        try:
            suppressed = await exit_(*details) if awaits else exit_(*details)
        except BaseException as raised:  # noqa: BLE001 -- the next exit sees it, and the caller raises the last one
            error = raised
            if not _cancels(raised):
                failure = raised
        else:
            if suppressed and error is not None and _cancels(error):
                error = failure
                ended = True
    if ended and error is None:
        await anyio.lowlevel.checkpoint_if_cancelled()
    return error, ended


def _cancels(exc: BaseException) -> bool:
    return isinstance(exc, anyio.get_cancelled_exc_class())


def _null(argument: _Argument, part: _Part) -> Any:
    if argument.null is _EMPTY:
        raise DecodeError(
            f"parameter {argument.name!r} requires the {part.description}, which is missing or null",
            parameter=argument.name,
        )
    return argument.null


def _decode(data: bytes, decode: Decoder, argument: _Argument, part: _Part) -> Any:
    try:
        return decode(data)
    except Exception as exc:
        raise DecodeError(
            f"parameter {argument.name!r} cannot decode the {part.description}: {exc}", parameter=argument.name
        ) from exc


def _split_optional(tp: Any) -> tuple[Any, bool]:
    """Split `T | None` into `T` and whether None is allowed, keeping `Annotated` metadata."""
    if get_origin(tp) is Annotated:
        inner, nullable = _split_optional(tp.__origin__)
        return Annotated[inner, *tp.__metadata__], nullable
    if get_origin(tp) in (Union, UnionType) and NoneType in (args := get_args(tp)):
        return reduce(or_, (arg for arg in args if arg is not NoneType)), True
    return tp, False


def callable_name(function: object) -> str:
    name = getattr(function, "__qualname__", None) or getattr(function, "__name__", None)
    return name or f"a {type(function).__qualname__} object"
