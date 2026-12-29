"""Produce records, after checking them, so that one that librdkafka cannot produce fails its own handler call or send."""

from collections.abc import Callable, Sequence
from typing import cast

from confluent_kafka import KafkaError, Message, Producer

from potik.core.errors import InvalidOutputError
from potik.core.topics import validate_topic_name
from potik.core.types import ProducerRecord

# What librdkafka adds to a message's key, value, and headers before it compares the size with message.max.bytes.
_MESSAGE_OVERHEAD = 36


def message_bytes(record: ProducerRecord) -> int:
    """Return the size of `record` that librdkafka compares with `message.max.bytes`.

    It checks everything that confluent-kafka would refuse. A header that UTF-8 cannot encode, e.g. a lone surrogate, even crashes the process there (confluent-kafka 2.16.2).

    Raises:
        TypeError: If a field has the wrong type.
        ValueError: If the topic's name is invalid, a number is out of range, or UTF-8 cannot encode a header.
    """
    topic, key, value, headers, partition, timestamp = cast(tuple[object, ...], record)
    validate_topic_name(topic)
    size = _MESSAGE_OVERHEAD
    for part, data in (("key", key), ("value", value)):
        if data is not None:
            if not isinstance(data, bytes):
                raise TypeError(f"the {part} must be bytes or None, not {type(data).__name__}")
            size += len(data)
    if type(partition) is not int or not -1 <= partition < 2**31:
        raise ValueError(f"the partition must be -1 or a partition number, got {partition!r}")
    if timestamp is not None and (type(timestamp) is not int or not 0 <= timestamp < 2**63):
        raise ValueError(f"the timestamp must be None or milliseconds since the Unix epoch, got {timestamp!r}")
    if headers is not None:
        if not isinstance(headers, (list, dict)):
            raise TypeError(f"the headers must be a list of pairs or a dict, not {type(headers).__name__}")
        for header in headers.items() if isinstance(headers, dict) else headers:
            size += _header_bytes(header)
    return size


def produce(
    client: Producer, record: ProducerRecord, on_delivery: Callable[[KafkaError | None, Message], None] | None = None
) -> None:
    """Queue `record` in librdkafka, which reads a 0 timestamp as the current time.

    Raises:
        BufferError: If librdkafka's queue is full.
    """
    topic, key, value, headers, partition, timestamp = record
    client.produce(topic, value, key, partition, on_delivery=on_delivery, timestamp=timestamp or 0, headers=headers)


def _header_bytes(header: object) -> int:
    if not isinstance(header, tuple) or len(header) != 2:
        raise TypeError(f"a header must be a (name, value) tuple, got {header!r}")
    name, value = header
    if not isinstance(name, str) or not (value is None or isinstance(value, (str, bytes))):
        raise TypeError(
            f"a header takes a str name and a str, bytes, or None value, got {type(name).__name__} and {type(value).__name__}"
        )
    size = 0
    for data in (name, value or b""):
        length = len(data.encode() if isinstance(data, str) else data)
        size += length + (length.bit_length() + 7) // 7  # with its length, as a zigzag varint
    return size


def check_outputs(outputs: object, source: str, max_message_bytes: int) -> None:
    """Raise `InvalidOutputError` unless `outputs`, which `source` returned, is a list or tuple of records that librdkafka can produce."""
    if isinstance(outputs, ProducerRecord):  # A tuple itself, so checked first.
        raise InvalidOutputError(f"{source} returned a ProducerRecord, not a list or tuple of them, e.g. [record]")
    if not isinstance(outputs, (list, tuple)):
        raise InvalidOutputError(f"{source} returned {type(outputs).__name__}, not a list or tuple of ProducerRecords")
    for output in cast(Sequence[object], outputs):
        if not isinstance(output, ProducerRecord):
            raise InvalidOutputError(f"{source} returned a {type(output).__name__} in its list, not a ProducerRecord")
        try:
            size = message_bytes(output)
        except (TypeError, ValueError) as exc:
            raise InvalidOutputError(f"{source} returned an invalid record to {output.topic!r}: {exc}") from exc
        if size > max_message_bytes:
            raise InvalidOutputError(
                f"{source} returned a record of {size} bytes to {output.topic!r}, "
                f"above the producer's message.max.bytes of {max_message_bytes}"
            )
