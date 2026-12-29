"""Retry or recover from a handler's exceptions with rules that are checked in order, like `except` clauses."""

import logging
import math
import random
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, cast

import anyio
from confluent_kafka import TIMESTAMP_NOT_AVAILABLE

from potik.core.errors import PermanentError
from potik.core.middleware import Middleware
from potik.core.topics import _validate_topic
from potik.core.types import ConsumerRecord, Headers, ProducerRecord, RecordHandler
from potik.middleware.topics import NamedTopic, _declared_topics, _topic_names

try:
    from opentelemetry.trace import get_current_span
except ImportError:  # Without the otel extra, ExceptionMiddleware records nothing on spans.
    get_current_span = None  # type: ignore[assignment]

__all__ = [
    "Backoff",
    "ExceptionMatch",
    "ExceptionMiddleware",
    "ExceptionRule",
    "ExponentialBackoff",
    "HandlerFailure",
    "Reraise",
    "RetryAfter",
    "RuleDecision",
    "dead_letter",
    "dead_letter_headers",
    "on",
    "reraise",
    "retry",
    "retry_forever",
    "skip",
]

type RuleDecision = RetryAfter | Sequence[ProducerRecord] | Reraise | None
"""What a rule returns.

It returns `RetryAfter` to call the handler again, a list or tuple of records to commit as the record's outputs, `Reraise` to let the exception propagate, or None to ask the next rule.
"""
type ExceptionRule[ExcT: Exception] = Callable[[HandlerFailure[ExcT]], RuleDecision | Awaitable[RuleDecision]]
"""A sync or async function of a `HandlerFailure` that returns a `RuleDecision`."""
type ExceptionMatch[ExcT: Exception] = type[ExcT] | tuple[type[ExcT], ...] | Callable[[Exception], bool]
"""The exceptions that `on()` applies a rule to: a type, a tuple of them as in an `except` clause, or a predicate."""
type Backoff = Callable[[HandlerFailure[Any]], float]
"""Returns the seconds to wait before the next attempt, e.g. from a `Retry-After` value that the exception carries."""

_logger = logging.getLogger(__name__)

# The prefix of the headers that `dead_letter_headers` adds.
_DLQ_PREFIX = "potik.dlq."
# The longest exception message in a dead letter's header, in characters. A validation error can list every field, and a header larger than the broker's message size limit would fail the dead letter's transaction.
_MAX_MESSAGE = 1000


@dataclass(frozen=True, kw_only=True)
class HandlerFailure[ExcT: Exception]:
    """What an exception rule decides on: the exception, the record, and the attempt.

    Attributes:
        exception: The handler's exception. For an `ExceptionGroup` that holds a single exception, e.g. from a task group in which one task failed, it is that exception.
        record: The input record.
        attempt: The number of handler calls of the record so far, including the failed one.
    """

    exception: ExcT
    record: ConsumerRecord
    attempt: int


@dataclass(frozen=True)
class RetryAfter:
    """A decision to call the handler again after `seconds`. A delay of zero or less retries at once.

    Raises:
        ValueError: If `seconds` is NaN, which would wait forever.
    """

    seconds: float

    def __post_init__(self) -> None:
        if math.isnan(self.seconds):
            raise ValueError("RetryAfter seconds must be a number, got NaN, which would wait forever")


@dataclass(frozen=True)
class Reraise:
    """A decision to ask no more rules and let the exception propagate, like a bare `raise` in an `except` clause.

    The exception then stops the partition, or fails the run (see `Config.stop_failed_partitions`).
    """


@dataclass(frozen=True, kw_only=True)
class ExponentialBackoff:
    """A backoff whose delay grows by a factor after each attempt, up to a cap.

    Args:
        initial_seconds: The delay after the first attempt.
        max_seconds: The longest delay, or None for no cap. The default cap keeps `retry_forever()` retrying at least every 30 seconds during a long outage.
        multiplier: The factor that multiplies the delay after each attempt.
        jitter: Whether each wait is a random time between zero and the computed delay, so that partitions do not retry in step.

    Raises:
        ValueError: If a delay is negative, `multiplier` is less than 1, or any numeric setting is NaN.
    """

    initial_seconds: float = 0.1
    max_seconds: float | None = 30.0
    multiplier: float = 2.0
    jitter: bool = False

    def __post_init__(self) -> None:
        if self.initial_seconds < 0 or math.isnan(self.initial_seconds):
            raise ValueError(f"initial_seconds must not be negative or NaN, got {self.initial_seconds!r}")
        if self.max_seconds is not None and (self.max_seconds < 0 or math.isnan(self.max_seconds)):
            raise ValueError(f"max_seconds must not be negative or NaN, got {self.max_seconds!r}")
        if self.multiplier < 1 or math.isnan(self.multiplier):
            raise ValueError(f"multiplier must be at least 1 and not NaN, got {self.multiplier!r}")

    def __call__(self, failure: HandlerFailure[Any]) -> float:
        try:
            delay = self.initial_seconds * self.multiplier ** (failure.attempt - 1)
        except OverflowError:  # Only the power can overflow, and zero times any power is still zero.
            delay = float("inf") if self.initial_seconds else 0.0
        if self.max_seconds is not None:
            delay = min(delay, self.max_seconds)
        return random.uniform(0, delay) if self.jitter else delay


class ExceptionMiddleware(Middleware):
    """Retries or recovers from a handler's exceptions by asking rules in order, like `except` clauses.

    With `potik.build_runtime()`, pass the rules as `exception_rules` instead of creating this middleware. Build rules with `on()`, `retry()`, `retry_forever()`, `skip()`, `reraise()`, and `dead_letter()`.

    The first rule that returns something other than None decides. A rule that raises counts as returning None: the middleware logs its exception and asks the next rule, so a failing recovery rule still leaves the record to a catch-all `dead_letter()` rule. `RetryAfter`, e.g. from `retry()`, calls the handler again after its delay. Records, e.g. from `skip()` or `dead_letter()`, commit as the record's outputs in place of the failure. `Reraise`, from `reraise()`, lets the exception propagate. An exception that no rule handles propagates as the handler raised it, and stops the partition, or fails the run (see `Config.stop_failed_partitions`).

    Rules see the single exception of an `ExceptionGroup` that holds only one, so `on(TimeoutError, ...)` matches a `TimeoutError` from a task group in the handler. A group of several exceptions stays a group, which `on(ExceptionGroup, ...)` or a function matches. Either way, an exception that no rule handles propagates as the handler raised it.

    A partition handles one record at a time, so a retry holds up its partition until the record succeeds or a later rule handles it. With key concurrency (see `Runtime`), a retry holds up only its key, though the records after it commit only once it succeeds or a rule handles it. A `retry()` rule that has used up its attempts returns None, so a later rule handles the exception. So does a `retry()` rule for a `PermanentError`, e.g. a `DecodeError`, which would fail the same way again.

    The middleware's `output_topics` collects its rules' (see `DeclaresOutputTopics`), e.g. the dead letter topics of `dead_letter()` rules, so that the topic check covers them.

    With the `otel` extra, the middleware records each exception that it retries or handles as an `exception` event on the current span. Inside `TracingMiddleware`, that span is the record's `process` span.

    Args:
        *rules: Sync or async functions of a `HandlerFailure` that return a `RuleDecision`, asked in order.

    Raises:
        TypeError: If a rule is a type or is not callable.

    Example:
        ```python
        ExceptionMiddleware(
            on(is_transient, retry(max_attempts=5)),
            on(Exception, dead_letter(dead_letters)),
        )
        ```
    """

    def __init__(self, *rules: ExceptionRule[Any]) -> None:
        for rule in rules:
            if isinstance(rule, type) or not callable(rule):
                raise TypeError(f"rules are functions of a HandlerFailure, got {rule!r}; match types with on()")
        self._rules = rules
        self.output_topics = tuple(topic for rule in rules for topic in _declared_topics(rule))

    async def handle(self, record: ConsumerRecord, call_next: RecordHandler) -> Sequence[ProducerRecord]:
        attempt = 1
        while True:
            try:
                return await call_next(record)
            except Exception as exc:
                failure = HandlerFailure(exception=_single(exc), record=record, attempt=attempt)
                decision = await self._decide(failure)
                if decision is None or isinstance(decision, Reraise):
                    raise
                if get_current_span is not None:
                    get_current_span().record_exception(failure.exception)
                if isinstance(decision, RetryAfter):
                    await anyio.sleep(decision.seconds)
                    attempt += 1
                    continue
                return decision

    async def _decide(self, failure: HandlerFailure[Exception]) -> RuleDecision:
        for rule in self._rules:
            try:
                decision = await _resolved(rule(failure))
            except Exception:
                record = failure.record
                _logger.exception(
                    "exception rule %r raised on %s [%s] at offset %s, so the next rule decides",
                    rule,
                    record.topic(),
                    record.partition(),
                    record.offset(),
                )
                continue
            if decision is not None:
                return decision
        return None


def _single(exc: Exception) -> Exception:
    """Return the exception that `exc` holds if it is a group of one, e.g. nested task groups', else `exc`."""
    while isinstance(exc, ExceptionGroup) and len(exc.exceptions) == 1:
        exc = exc.exceptions[0]
    return exc


def on[ExcT: Exception](
    match: ExceptionMatch[ExcT], rule: ExceptionRule[ExcT], *, topics: Iterable[NamedTopic | str] | None = None
) -> ExceptionRule[Exception]:
    """Apply `rule` only to matching exceptions, and optionally only to some topics.

    For other exceptions and topics, the returned rule returns None, so the next rule decides.

    Args:
        match: An exception type, a tuple of them as in an `except` clause, or a function that takes the exception and returns whether it matches.
        rule: The rule to apply.
        topics: The topics whose records the rule applies to, as `Topic`s or names, or None for every topic.

    Raises:
        TypeError: If `match` names something other than `Exception` subclasses.
        ValueError: If a topic name is invalid.

    Example:
        ```python
        on(TimeoutError, retry(max_attempts=5), topics=[orders])
        ```
    """
    matches: Callable[[Exception], bool]
    if isinstance(match, (type, tuple)):
        types = match if isinstance(match, tuple) else (match,)
        for exc_type in types:
            if not (isinstance(exc_type, type) and issubclass(exc_type, Exception)):
                raise TypeError(f"on() matches Exception subclasses, got {exc_type!r}")

        def matches(exc: Exception) -> bool:
            return isinstance(exc, types)
    else:
        matches = match
    return _Matched(
        matches, cast(ExceptionRule[Exception], rule), None if topics is None else frozenset(_topic_names(topics))
    )


@dataclass(frozen=True, slots=True)
class _Matched:
    matches: Callable[[Exception], bool]
    rule: ExceptionRule[Exception]
    topics: frozenset[str] | None

    @property
    def output_topics(self) -> Sequence[str]:
        return _declared_topics(self.rule)

    def __call__(self, failure: HandlerFailure[Exception]) -> RuleDecision | Awaitable[RuleDecision]:
        if self.topics is not None and failure.record.topic() not in self.topics:
            return None
        return self.rule(failure) if self.matches(failure.exception) else None


def retry(*, max_attempts: int, backoff: Backoff | None = None) -> ExceptionRule[Exception]:
    """Retry until the handler has run `max_attempts` times, then pass the exception to the next rule.

    A `PermanentError`, e.g. a `DecodeError`, goes straight to the next rule, because retrying cannot fix it.

    Args:
        max_attempts: The maximum number of handler calls of a record, including the first.
        backoff: Returns the seconds to wait before each retry. Defaults to `ExponentialBackoff()`.

    Raises:
        ValueError: If `max_attempts` is not a positive integer.
    """
    if type(max_attempts) is not int or max_attempts < 1:
        raise ValueError(f"max_attempts must be a positive integer, got {max_attempts!r}")
    return _Retry(max_attempts, ExponentialBackoff() if backoff is None else backoff)


def retry_forever(*, backoff: Backoff | None = None) -> ExceptionRule[Exception]:
    """Retry until the handler succeeds.

    Like `retry()`, it passes a `PermanentError` to the next rule. Its partition makes no progress until the record succeeds.

    Args:
        backoff: Returns the seconds to wait before each retry. Defaults to `ExponentialBackoff()`.
    """
    return _Retry(None, ExponentialBackoff() if backoff is None else backoff)


@dataclass(frozen=True, slots=True)
class _Retry:
    max_attempts: int | None
    backoff: Backoff

    def __call__(self, failure: HandlerFailure[Exception]) -> RetryAfter | None:
        if isinstance(failure.exception, PermanentError):
            return None
        if self.max_attempts is not None and failure.attempt >= self.max_attempts:
            return None
        return RetryAfter(self.backoff(failure))


def reraise() -> ExceptionRule[Exception]:
    """Ask no more rules and let the exception propagate, so that it stops the partition.

    Put it before a rule that handles every exception, e.g. `on(InvalidOutputError, reraise())` before a `dead_letter()` rule. With `Config(stop_failed_partitions=False)`, the exception fails the run instead.
    """

    def rule(failure: HandlerFailure[Exception]) -> Reraise:
        return Reraise()

    return rule


def skip() -> ExceptionRule[Exception]:
    """Drop the failed record: commit its offset with no outputs."""

    def rule(failure: HandlerFailure[Exception]) -> Sequence[ProducerRecord]:
        return ()

    return rule


def dead_letter_headers(failure: HandlerFailure[Exception]) -> list[tuple[str, str | None]]:
    """Return the headers that `dead_letter()` adds by default.

    - `potik.dlq.source.topic`, `potik.dlq.source.partition`, and `potik.dlq.source.offset`: where the record came from.
    - `potik.dlq.source.timestamp`: the record's timestamp, in milliseconds since the Unix epoch, if it has one. The dead letter's own timestamp is the time it is written, so that the dead letter topic's retention counts from then.
    - `potik.dlq.exception.type`: the exception's qualified class name.
    - `potik.dlq.exception.message`: `str()` of the exception, which may contain data from the record. A message longer than 1000 characters is cut, and ends with `...`.
    - `potik.dlq.attempts`: the number of handler calls.

    Args:
        failure: The failed record and its exception.
    """
    record, exception = failure.record, failure.exception
    message = str(exception)
    if len(message) > _MAX_MESSAGE:
        message = f"{message[: _MAX_MESSAGE - 3]}..."
    timestamp_type, timestamp = record.timestamp()
    return [
        ("potik.dlq.source.topic", record.topic()),
        ("potik.dlq.source.partition", str(record.partition())),
        ("potik.dlq.source.offset", str(record.offset())),
        *([] if timestamp_type == TIMESTAMP_NOT_AVAILABLE else [("potik.dlq.source.timestamp", str(timestamp))]),
        ("potik.dlq.exception.type", f"{type(exception).__module__}.{type(exception).__qualname__}"),
        ("potik.dlq.exception.message", message),
        ("potik.dlq.attempts", str(failure.attempt)),
    ]


def dead_letter(
    topic: NamedTopic | str,
    *,
    headers: Callable[[HandlerFailure[Exception]], Iterable[tuple[str, str | bytes | None]]] = dead_letter_headers,
) -> ExceptionRule[Exception]:
    """Write a copy of the failed record to `topic`, as the record's outputs.

    The copy commits in the same transaction as the failed record's offset. It keeps the record's key, value, and headers as bytes, even if they do not decode, and adds the headers that `headers` returns. It drops the record's `potik.dlq.*` headers, and any header with the name of an added one, so that a dead letter that fails again describes only its latest failure. The producer's partitioner picks its partition from the key, because the dead letter topic may have fewer partitions than the input's.

    The rule declares `topic` as its output topic, so the topic check covers it. To write a different dead letter, write a rule of your own and declare its topic, e.g. in `Router(output_topics=...)`.

    Args:
        topic: The dead letter topic, as a `Topic` or a name.
        headers: Returns the headers to add, e.g. names that your dead letter consumers expect, or `dead_letter_headers` without the exception message. Defaults to `dead_letter_headers`.
    """
    name = topic if isinstance(topic, str) else topic.name
    _validate_topic(name)
    return _DeadLetters(name, headers)


@dataclass(frozen=True, slots=True)
class _DeadLetters:
    topic: str
    headers: Callable[[HandlerFailure[Exception]], Iterable[tuple[str, str | bytes | None]]]

    @property
    def output_topics(self) -> Sequence[str]:
        return (self.topic,)

    def __call__(self, failure: HandlerFailure[Exception]) -> Sequence[ProducerRecord]:
        record = failure.record
        received = record.headers() or ()
        added = list(self.headers(failure))
        # A dead letter describes only its latest failure, e.g. of a record that a retry topic sent back.
        replaced = {name for name, _ in added}
        headers: Headers = [
            *(
                (name, value)
                for name, value in (received.items() if isinstance(received, Mapping) else received)
                if name not in replaced and not name.startswith(_DLQ_PREFIX)
            ),
            *added,
        ]
        return (ProducerRecord(self.topic, record.key(), record.value(), headers),)


async def _resolved[T](value: T | Awaitable[T]) -> T:
    if isinstance(value, Awaitable):
        return await cast(Awaitable[T], value)
    return cast(T, value)
