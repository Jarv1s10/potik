"""Exception rules, composed around a checked handler as a run composes them."""

import math
from collections.abc import Sequence

import anyio
import pytest
from confluent_kafka import Message

from potik import ConsumerRecord, InvalidOutputError, ProducerRecord
from potik.core.middleware import with_output_check, wrap_in_middleware
from potik.middleware import (
    ExceptionMiddleware,
    ExponentialBackoff,
    HandlerFailure,
    RetryAfter,
    dead_letter,
    on,
    reraise,
    retry,
    retry_forever,
)

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("parameter", ["initial_seconds", "max_seconds", "multiplier"])
def test_backoff_rejects_nan_at_construction(parameter: str) -> None:
    """Reject invalid backoff settings before a handler fails or a NaN cap silently goes unused."""
    with pytest.raises(ValueError, match=rf"{parameter}.*NaN"):
        ExponentialBackoff(**{parameter: math.nan})


@pytest.mark.parametrize("forever", [False, True], ids=["retry", "retry-forever"])
def test_retry_keeps_a_falsy_custom_backoff(forever: bool) -> None:
    """A supplied backoff need not be truthy to decide the delay."""

    class NoWait:
        def __bool__(self) -> bool:
            return False

        def __call__(self, failure: HandlerFailure[Exception]) -> float:
            return 0.0

    backoff = NoWait()
    rule = retry_forever(backoff=backoff) if forever else retry(max_attempts=2, backoff=backoff)
    failure = HandlerFailure(exception=TimeoutError(), record=Message(), attempt=1)
    assert rule(failure) == RetryAfter(0)


async def test_fail_stops_the_rules_before_a_rule_for_every_exception() -> None:
    """An invalid result stops the partition instead of reaching the dead letter rule."""

    async def handler(record: ConsumerRecord) -> Sequence[ProducerRecord]:
        return ProducerRecord("accepted")  # ty: ignore[invalid-return-type]

    rules = (on(InvalidOutputError, reraise()), on(Exception, dead_letter("dead")))
    handle = wrap_in_middleware(
        [ExceptionMiddleware(*rules)], "handle", with_output_check(handler, "the handler", 1_000_000)
    )
    with pytest.raises(InvalidOutputError, match="the handler returned a ProducerRecord, not a list or tuple"):
        await handle(Message(topic="orders", partition=0, offset=0))


def test_dead_letters_add_the_headers_function_s_headers_after_the_record_s() -> None:
    def headers(failure: HandlerFailure[Exception]) -> list[tuple[str, str]]:
        return [("kafka_dlt-original-topic", failure.record.topic())]

    record = Message(topic="orders", partition=0, offset=0, key=b"k", value=b"v", headers=[("tenant", b"acme")])
    failure = HandlerFailure(exception=TimeoutError(), record=record, attempt=1)
    assert dead_letter("dead", headers=headers)(failure) == (
        ProducerRecord("dead", b"k", b"v", [("tenant", b"acme"), ("kafka_dlt-original-topic", "orders")]),
    )


def test_a_dead_letter_that_fails_again_replaces_the_earlier_failure_s_headers() -> None:
    """Received `potik.dlq.*` headers, and received headers with an added name, give way to the new failure's."""

    def headers(failure: HandlerFailure[Exception]) -> list[tuple[str, str]]:
        return [("potik.dlq.attempts", "1"), ("x-failure", "new")]

    received = [("tenant", b"acme"), ("potik.dlq.exception.message", b"old"), ("x-failure", b"old")]
    record = Message(topic="orders.retry", partition=0, offset=0, headers=received)
    failure = HandlerFailure(exception=TimeoutError(), record=record, attempt=1)
    (output,) = dead_letter("dead", headers=headers)(failure)
    assert output.headers == [("tenant", b"acme"), ("potik.dlq.attempts", "1"), ("x-failure", "new")]


async def test_rules_see_the_single_exception_of_a_task_group() -> None:
    """A group of several exceptions stays a group, and an unhandled exception propagates as the handler raised it."""
    attempts = 0

    async def handler(record: ConsumerRecord) -> Sequence[ProducerRecord]:
        nonlocal attempts
        attempts += 1
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(anyio.sleep_forever)
            if attempts == 1:
                raise ExceptionGroup("nested", [TimeoutError("first")])
            raise ValueError("second")
        return []

    seen: list[Exception] = []

    def retry_timeouts(failure: HandlerFailure[TimeoutError]) -> RetryAfter:
        seen.append(failure.exception)
        return RetryAfter(0)

    handle = wrap_in_middleware(
        [ExceptionMiddleware(on(TimeoutError, retry_timeouts))],
        "handle",
        with_output_check(handler, "the handler", 1_000_000),
    )
    with pytest.raises(ExceptionGroup) as caught:
        await handle(Message(topic="orders", partition=0, offset=0))
    assert [type(exc) for exc in seen] == [TimeoutError]
    assert caught.group_contains(ValueError, match="second")

    several = ExceptionGroup("several", [TimeoutError(), TimeoutError()])

    async def failing(record: ConsumerRecord) -> Sequence[ProducerRecord]:
        raise several

    handle = wrap_in_middleware(
        [ExceptionMiddleware(on(TimeoutError, retry_timeouts))],
        "handle",
        with_output_check(failing, "the handler", 1_000_000),
    )
    with pytest.raises(ExceptionGroup) as caught:
        await handle(Message(topic="orders", partition=0, offset=0))
    assert caught.value is several


async def test_a_nan_delay_passes_the_exception_on_instead_of_waiting_forever(caplog: pytest.LogCaptureFixture) -> None:
    """A backoff computed as NaN, e.g. from a malformed Retry-After value, makes its rule raise, so the handler's own failure propagates."""

    async def handler(record: ConsumerRecord) -> Sequence[ProducerRecord]:
        raise TimeoutError("slow")

    handle = wrap_in_middleware(
        [ExceptionMiddleware(lambda failure: RetryAfter(math.nan))],
        "handle",
        with_output_check(handler, "the handler", 1_000_000),
    )
    with anyio.fail_after(1), pytest.raises(TimeoutError, match="slow") as caught:
        await handle(Message(topic="orders", partition=0, offset=0))
    assert caught.value.__context__ is None
    [logged] = caplog.records
    assert logged.exc_info is not None
    assert isinstance(logged.exc_info[1], ValueError)


async def test_a_rule_that_raises_leaves_the_exception_to_the_next_rule(caplog: pytest.LogCaptureFixture) -> None:
    """A failing recovery rule, e.g. one whose database is down, still leaves the record to the catch-all rule."""

    async def handler(record: ConsumerRecord) -> Sequence[ProducerRecord]:
        raise TimeoutError("slow")

    async def recover(failure: HandlerFailure[TimeoutError]) -> Sequence[ProducerRecord]:
        raise ConnectionError("recovery database is down")

    rules = (on(TimeoutError, recover), on(Exception, dead_letter("dead")))
    handle = wrap_in_middleware(
        [ExceptionMiddleware(*rules)], "handle", with_output_check(handler, "the handler", 1_000_000)
    )
    [letter] = await handle(Message(topic="orders", partition=0, offset=0))
    assert letter.topic == "dead"
    assert dict(letter.headers or ())["potik.dlq.exception.type"] == "builtins.TimeoutError"
    [logged] = caplog.records
    assert "raised on orders [0] at offset 0, so the next rule decides" in logged.getMessage()
    assert logged.exc_info is not None
    assert isinstance(logged.exc_info[1], ConnectionError)
