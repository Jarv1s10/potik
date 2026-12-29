"""Typed handlers for Kafka topics.

Declare each `Topic` with the types and serdes of its keys and values, register handlers on a `Router`, and build a core `Runtime` from the routers with `build_runtime()`. The package also re-exports the core names that services use.
"""

from potik.build import build_runtime
from potik.core.config import Config
from potik.core.errors import InvalidOutputError, PermanentError, PotikError
from potik.core.offsets import OffsetPolicy, PartitionOffsets, resume_or_earliest, resume_or_fail, resume_or_latest
from potik.core.producer import Producer, open_producer, open_producer_from_config
from potik.core.replies import PendingReply, ReplyListener, open_reply_listener
from potik.core.runtime import Runtime
from potik.core.types import (
    ConsumerRecord,
    Delivery,
    ProducerRecord,
    RuntimeStatus,
)
from potik.handler import Context, DecodeError, Depends, HandlerResult, Header, Key
from potik.middleware.topics import TopicCheckError
from potik.router import RegistrationError, Router
from potik.topic import EncodeError, OutputTopic, Topic

__all__ = [
    "Config",
    "ConsumerRecord",
    "Context",
    "DecodeError",
    "Delivery",
    "Depends",
    "EncodeError",
    "HandlerResult",
    "Header",
    "InvalidOutputError",
    "Key",
    "OffsetPolicy",
    "OutputTopic",
    "PartitionOffsets",
    "PendingReply",
    "PermanentError",
    "PotikError",
    "Producer",
    "ProducerRecord",
    "RegistrationError",
    "ReplyListener",
    "Router",
    "Runtime",
    "RuntimeStatus",
    "Topic",
    "TopicCheckError",
    "build_runtime",
    "open_producer",
    "open_producer_from_config",
    "open_reply_listener",
    "resume_or_earliest",
    "resume_or_fail",
    "resume_or_latest",
]
