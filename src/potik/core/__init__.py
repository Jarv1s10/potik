"""The core runtime, a minimal wrapper around `confluent-kafka`.

It works without the typed layer: a handler takes a raw `ConsumerRecord` and returns a list or tuple of `ProducerRecord`s.
"""

from potik.core.config import Config
from potik.core.errors import (
    InvalidOffsetError,
    InvalidOutputError,
    PartitionsLostError,
    PermanentError,
    PotikError,
    UnexpectedCancellationError,
)
from potik.core.middleware import Middleware, ProducerScope, RunScope
from potik.core.offsets import (
    OffsetPolicy,
    PartitionOffsets,
    resume_or_earliest,
    resume_or_fail,
    resume_or_latest,
)
from potik.core.producer import Producer, open_producer, open_producer_from_config
from potik.core.replies import PendingReply, ReplyListener, open_reply_listener
from potik.core.runtime import Runtime
from potik.core.types import (
    ConsumerRecord,
    Delivery,
    Headers,
    PartitionStatus,
    ProducerRecord,
    RecordHandler,
    RecordSender,
    RuntimeStatus,
    Transaction,
)

__all__ = [
    "Config",
    "ConsumerRecord",
    "Delivery",
    "Headers",
    "InvalidOffsetError",
    "InvalidOutputError",
    "Middleware",
    "OffsetPolicy",
    "PartitionOffsets",
    "PartitionStatus",
    "PartitionsLostError",
    "PendingReply",
    "PermanentError",
    "PotikError",
    "Producer",
    "ProducerRecord",
    "ProducerScope",
    "RecordHandler",
    "RecordSender",
    "ReplyListener",
    "RunScope",
    "Runtime",
    "RuntimeStatus",
    "Transaction",
    "UnexpectedCancellationError",
    "open_producer",
    "open_producer_from_config",
    "open_reply_listener",
    "resume_or_earliest",
    "resume_or_fail",
    "resume_or_latest",
]
