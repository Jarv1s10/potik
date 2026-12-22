"""The check of a handler's outputs, compared with the confluent-kafka producer that takes them."""

from typing import Any

import anyio
import pytest
from confluent_kafka import KafkaError, KafkaException, Message, Producer

from potik import Config, InvalidOutputError, ProducerRecord, Runtime
from potik.core import ConsumerRecord
from potik.core.outputs import _check_outputs, _message_bytes

LIMIT = 1_000_000


@pytest.fixture
def client() -> Producer:
    """Return a producer without a broker, which checks and queues a record but never sends it."""
    return Producer({"bootstrap.servers": "127.0.0.1:1", "log_level": 0, "message.max.bytes": LIMIT})


def produce(client: Producer, record: ProducerRecord) -> None:
    topic, key, value, headers, partition, timestamp = record
    client.produce(topic, value, key, partition, timestamp=timestamp or 0, headers=headers)
    client.purge()


@pytest.mark.parametrize(
    "headers",
    [
        None,
        [],
        {"a": b"1", "b": None},
        [("a", b""), ("a", "text"), ("", b"x")],
        [("é", "ї" * 40)],  # Counted in UTF-8 bytes.
        *([("n" * length, b"v" * length)] for length in (63, 64, 8191, 8192)),  # Where the length takes a byte more.
    ],
)
def test_the_size_check_draws_the_line_where_librdkafka_does(client: Producer, headers: Any) -> None:
    room = LIMIT - _message_bytes(ProducerRecord("t", b"key", b"", headers))
    largest = ProducerRecord("t", b"key", b"v" * room, headers)
    _check_outputs([largest], "the handler", LIMIT)
    produce(client, largest)
    too_large = largest._replace(value=b"v" * (room + 1))
    with pytest.raises(InvalidOutputError, match="1000001 bytes to 't', above the producer's message.max.bytes"):
        _check_outputs([too_large], "the handler", LIMIT)
    with pytest.raises(KafkaException) as raised:
        produce(client, too_large)
    assert raised.value.args[0].code() == KafkaError.MSG_SIZE_TOO_LARGE


VALID = ProducerRecord("t", b"k", b"v")


@pytest.mark.parametrize(
    "fields",
    [
        {"topic": None},
        {"key": 1},
        {"value": 1.5},
        {"value": bytearray(b"v")},
        {"partition": None},
        {"partition": "1"},
        {"partition": 2**31},
        {"timestamp": 1.5},
        {"timestamp": 2**63},
        {"headers": "a"},
        {"headers": [("a",)]},
        {"headers": [("a", 1)]},
        {"headers": {"a": 1}},
    ],
    ids=str,
)
def test_what_the_client_refuses_is_an_invalid_output(client: Producer, fields: dict[str, Any]) -> None:
    record = VALID._replace(**fields)
    with pytest.raises((TypeError, ValueError, OverflowError)):
        produce(client, record)
    with pytest.raises(InvalidOutputError, match="the handler returned an invalid record"):
        _check_outputs([record], "the handler", LIMIT)


@pytest.mark.parametrize("header", [("a", "\ud800"), ("\ud800", b"1"), (b"a", b"1")], ids=ascii)
def test_a_header_that_the_client_mishandles_is_an_invalid_output(header: Any) -> None:
    """The client crashes the process on a lone surrogate, which UTF-8 cannot encode, and sends the name `b"a"` as the text `b'a'`."""
    with pytest.raises(InvalidOutputError, match="surrogates not allowed|a header takes a str name"):
        _check_outputs([VALID._replace(headers=[header])], "the handler", LIMIT)


@pytest.mark.parametrize("options", ["options", "producer_options"])
def test_a_runtime_checks_the_size_that_its_producer_is_configured_with(options: str) -> None:
    async def handler(record: ConsumerRecord) -> list[ProducerRecord]:
        return [VALID._replace(value=b"v" * 2000)]

    config = Config(bootstrap_servers="localhost:1", group_id="g", **{options: {"message.max.bytes": "1500"}})
    with pytest.raises(InvalidOutputError, match="message.max.bytes of 1500"):
        anyio.run(Runtime(config, ["in"], handler)._handler, Message(topic="in", partition=0, offset=0))
