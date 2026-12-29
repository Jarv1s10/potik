"""The Producer's contract without a broker: its owned options, its lifecycle, and failed deliveries."""

from collections.abc import AsyncGenerator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass

import anyio
import pytest
from confluent_kafka import KafkaError, KafkaException

from potik import Config, Delivery, ProducerRecord, open_producer, open_producer_from_config
from potik.core import Middleware, ProducerScope, RunScope
from potik.core.types import RecordSender

pytestmark = pytest.mark.anyio

# No broker listens there, so every send times out after message.timeout.ms.
UNREACHABLE = "127.0.0.1:1"
TIMEOUT = {"message.timeout.ms": 300, "log_level": 0}


async def test_options_cannot_weaken_its_guarantees() -> None:
    for option in ("acks", "enable.idempotence", "transactional.id", "on_delivery"):
        with pytest.raises(ValueError, match="settings that the producer manages"):
            async with open_producer(UNREACHABLE, options={option: "x"}):
                pass


async def test_a_producer_from_a_config_reuses_the_runtimes_client_options() -> None:
    scopes: list[RunScope | ProducerScope] = []

    class Scopes(Middleware):
        def lifespan(self, scope: RunScope | ProducerScope) -> AbstractAsyncContextManager[None]:
            scopes.append(scope)
            return super().lifespan(scope)

    config = Config(
        bootstrap_servers=UNREACHABLE,
        group_id="g",
        options={"client.id": "shop", "log_level": 0},
        producer_options={"linger.ms": 7},
    )
    async with open_producer_from_config(config, middleware=[Scopes()]):
        pass
    (scope,) = scopes
    expected = {"bootstrap.servers": UNREACHABLE, "client.id": "shop", "linger.ms": 7}
    assert expected.items() <= scope.client_options.items()


async def test_sends_only_while_open() -> None:
    sent = []

    class Sent(Middleware):
        async def send(self, record: ProducerRecord, call_next: RecordSender) -> Delivery:
            sent.append(record)
            return await call_next(record)

    async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[Sent()]) as producer:
        pass
    with pytest.raises(RuntimeError, match="producer is closed"):
        await producer.send(ProducerRecord("orders", b"k", b"v"))
    assert not sent  # The middleware's lifespan has ended.


async def test_an_undelivered_send_raises() -> None:
    async with open_producer(UNREACHABLE, options=TIMEOUT) as producer:
        with pytest.raises(KafkaException) as raised:
            await producer.send(ProducerRecord("orders", b"k", b"v"))
    assert raised.value.args[0].code() == KafkaError._MSG_TIMED_OUT
    assert producer.failure is None  # A timeout is not fatal.


async def test_a_record_that_the_client_cannot_take_fails_its_send() -> None:
    async with open_producer(UNREACHABLE, options=TIMEOUT) as producer:
        with pytest.raises(TypeError, match="the key must be bytes or None, not int"):
            await producer.send(ProducerRecord("orders", 1, b"v"))  # ty: ignore[invalid-argument-type]
        with pytest.raises(ValueError, match="surrogates not allowed"):  # It crashed the process in confluent-kafka.
            await producer.send(ProducerRecord("orders", b"k", b"v", [("a", "\ud800")]))


async def test_exit_waits_for_and_raises_an_abandoned_send() -> None:
    """A cancelled send stays queued, so the exit waits for its report, and raises the failure nobody saw."""
    with pytest.raises(KafkaException) as raised:
        async with open_producer(UNREACHABLE, options=TIMEOUT) as producer:
            with anyio.move_on_after(0.05):
                await producer.send(ProducerRecord("orders", b"k", b"v"))
    assert raised.value.args[0].code() == KafkaError._MSG_TIMED_OUT


async def test_exit_fails_the_sends_left_after_close_timeout() -> None:
    """An outage would hold a send for message.timeout.ms, past the supervisor's deadline."""
    with pytest.raises(ValueError, match="close_timeout must not be negative"):
        async with open_producer(UNREACHABLE, close_timeout=-1):
            pass
    with anyio.fail_after(5), pytest.raises(KafkaException) as raised:
        async with open_producer(UNREACHABLE, options={"log_level": 0}, close_timeout=0.2) as producer:
            with anyio.move_on_after(0.05):
                await producer.send(ProducerRecord("orders", b"k", b"v"))
    assert raised.value.args[0].code() == KafkaError._PURGE_QUEUE


async def test_middleware_wraps_each_send() -> None:
    seen: list[tuple[str, object]] = []

    class Recording(Middleware):
        def __init__(self, name: str) -> None:
            self.name = name

        async def send(self, record: ProducerRecord, call_next: RecordSender) -> Delivery:
            seen.append((self.name, record.headers))
            try:
                return await call_next(record._replace(headers=[("by", self.name.encode())]))
            except KafkaException as exc:
                seen.append((self.name, exc.args[0].code()))
                raise

    async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[Recording("outer")]) as producer:
        with pytest.raises(KafkaException):
            await producer.send(ProducerRecord("orders", b"k", b"v"))
    assert seen == [("outer", None), ("outer", KafkaError._MSG_TIMED_OUT)]


async def test_middleware_lifespans_surround_the_open_producer() -> None:
    """Lifespans enter outermost first, and exit in reverse with the owner's error, which they cannot suppress."""
    events: list[str] = []

    class Lifespan(Middleware):
        def __init__(self, name: str) -> None:
            self.name = name

        @asynccontextmanager
        async def lifespan(self, scope: RunScope | ProducerScope) -> AsyncGenerator[None]:
            assert isinstance(scope, ProducerScope)
            events.append(f"enter {self.name}")
            try:
                yield
            except ValueError:
                events.append(f"exit {self.name}")  # and suppress it

    middleware = [Lifespan("outer"), Lifespan("inner")]
    with pytest.raises(ValueError, match="owner"):
        async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=middleware):
            assert events == ["enter outer", "enter inner"]
            raise ValueError("owner")
    assert events == ["enter outer", "enter inner", "exit inner", "exit outer"]


async def test_a_middleware_lifespan_may_hold_a_task_group_open() -> None:
    class Refresher(Middleware):
        @asynccontextmanager
        async def lifespan(self, scope: RunScope | ProducerScope) -> AsyncGenerator[None]:
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(anyio.sleep_forever)
                yield
                tasks.cancel_scope.cancel()

    async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[Refresher()]):
        pass

    with anyio.CancelScope() as scope:
        async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[Refresher()]):
            scope.cancel()
            await anyio.sleep_forever()
    assert scope.cancelled_caught


async def test_a_dead_polling_thread_fails_pending_and_later_sends() -> None:
    """A callback that raises stops the polling thread, so no delivery report comes. The exit must not wait for one."""

    broken = False

    def error_cb(error: KafkaError) -> None:
        nonlocal broken
        if not broken:  # Once, or closing the client raises it again.
            broken = True
            raise RuntimeError("a broken callback")

    # Closing the client waits for the queued record until message.timeout.ms.
    options = {"error_cb": error_cb, "message.timeout.ms": 1000, "log_level": 0}
    with anyio.fail_after(5):
        async with open_producer(UNREACHABLE, options=options) as producer:
            with pytest.raises(KafkaException, match="a broken callback") as raised:
                await producer.send(ProducerRecord("orders", b"k", b"v"))
            assert raised.value.args[0].fatal()
            assert producer.failure is not None
            with pytest.raises(KafkaException, match="a broken callback"):
                await producer.send(ProducerRecord("orders", b"k", b"v"))


async def test_a_middleware_instance_serves_one_owner_once() -> None:
    """An instance listed twice, or entered by an earlier owner, would share its state, so the open fails."""

    @dataclass(frozen=True, slots=True)
    class Frozen(Middleware):
        name: str

    twice = Frozen("twice")
    with pytest.raises(RuntimeError, match="this Frozen was already used"):
        async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[twice, twice]):
            pass
    used = Frozen("used")
    async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[used]):
        pass
    with pytest.raises(RuntimeError, match="this Frozen was already used"):
        async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[used]):
            pass
    async with open_producer(UNREACHABLE, options=TIMEOUT, middleware=[Frozen("used")]):
        pass  # An equal instance is another instance.
