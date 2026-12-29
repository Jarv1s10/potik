"""The messaging semantic conventions' attributes that tracing and metrics share.

Requires the `otel` extra.
"""

from opentelemetry.semconv._incubating.attributes.messaging_attributes import (
    MESSAGING_OPERATION_NAME,
    MESSAGING_OPERATION_TYPE,
    MESSAGING_SYSTEM,
    MessagingOperationTypeValues,
    MessagingSystemValues,
)
from opentelemetry.util.types import AttributeValue

from potik.core.types import Transaction
from potik.middleware.exception import unwrap_single_exception

type Attributes = dict[str, AttributeValue]

KAFKA: Attributes = {MESSAGING_SYSTEM: MessagingSystemValues.KAFKA.value}


def operation_attributes(name: str, kind: MessagingOperationTypeValues) -> Attributes:
    return {**KAFKA, MESSAGING_OPERATION_NAME: name, MESSAGING_OPERATION_TYPE: kind.value}


# A transaction with outputs sends them. One without outputs only commits its offsets.
SEND = operation_attributes("send", MessagingOperationTypeValues.SEND)
SETTLE = operation_attributes("commit", MessagingOperationTypeValues.SETTLE)


def error_type(exc: Exception) -> str:
    """Return `error.type`: the qualified class name of the single exception of a group of one, as rules see it (ADR 0015)."""
    exc = unwrap_single_exception(exc)
    return f"{type(exc).__module__}.{type(exc).__qualname__}"


def destination_topic(transaction: Transaction) -> str | None:
    """Return the one topic of a transaction's outputs, or of its offsets if it has none, or None if there are several."""
    outputs = transaction.outputs
    topics = {output.topic for output in outputs} if outputs else {topic for topic, _ in transaction.offsets}
    return next(iter(topics)) if len(topics) == 1 else None
