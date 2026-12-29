"""How offset policies pick a newly assigned partition's start."""

import time
from typing import cast

import pytest
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from potik.core import InvalidOffsetError, PartitionOffsets, resume_or_earliest, resume_or_fail, resume_or_latest
from potik.core._consumer import read_committed_offsets, read_watermarks
from potik.core.offsets import pick_start_offset


def offsets(committed: int | None, reads: list[None] | None = None) -> PartitionOffsets:
    def watermarks() -> tuple[int, int]:
        if reads is not None:
            reads.append(None)
        return 5, 9

    return PartitionOffsets("orders", 0, committed, watermarks=watermarks)


def test_policies_resume_the_committed_offset_without_reading_the_log() -> None:
    reads: list[None] = []
    for policy in (resume_or_earliest, resume_or_latest, resume_or_fail):
        assert pick_start_offset(policy, offsets(7, reads)) == 7
    assert reads == []


def test_policies_differ_only_without_a_committed_offset() -> None:
    reads: list[None] = []
    assert pick_start_offset(resume_or_earliest, offsets(None, reads)) == 5
    assert pick_start_offset(resume_or_latest, offsets(None)) == 9
    with pytest.raises(InvalidOffsetError, match="no committed offset"):
        pick_start_offset(resume_or_fail, offsets(None))
    assert len(reads) == 1  # Read once, for the policy and the range check.


def test_a_position_outside_the_log_is_rejected() -> None:
    with pytest.raises(InvalidOffsetError, match=r"within the log \[5, 9\]"):
        pick_start_offset(lambda _: 10, offsets(None))


class FlakyConsumer:
    """Fails its reads with `errors`, in order, then returns the log's bounds or the committed offsets."""

    def __init__(self, *errors: int) -> None:
        self.errors = list(errors)

    def get_watermark_offsets(self, position: TopicPartition, timeout: float) -> tuple[int, int]:
        self._fail()
        return 5, 9

    def committed(self, partitions: list[TopicPartition], timeout: float) -> list[TopicPartition]:
        self._fail()
        return [TopicPartition(tp.topic, tp.partition, 7) for tp in partitions]

    def _fail(self) -> None:
        if self.errors:
            raise KafkaException(KafkaError(self.errors.pop(0)))


def test_reading_the_log_bounds_retries_a_lost_connection() -> None:
    consumer = FlakyConsumer(KafkaError._TRANSPORT, KafkaError._DESTROY_BROKER, KafkaError._UNKNOWN_PARTITION)
    deadline = time.monotonic() + 10
    assert read_watermarks(cast(Consumer, consumer), TopicPartition("orders", 0), deadline) == (5, 9)


def test_reading_the_log_bounds_fails_on_other_errors_and_at_the_deadline() -> None:
    position = TopicPartition("orders", 0)
    with pytest.raises(KafkaException, match="UNKNOWN_TOPIC_OR_PART"):
        consumer = FlakyConsumer(KafkaError.UNKNOWN_TOPIC_OR_PART)
        read_watermarks(cast(Consumer, consumer), position, time.monotonic() + 10)
    with pytest.raises(TimeoutError, match=r"orders\[0\]"):
        read_watermarks(cast(Consumer, FlakyConsumer(*[KafkaError._TRANSPORT] * 100)), position, time.monotonic() + 0.3)


def test_reading_committed_offsets_retries_a_timed_out_or_moved_coordinator() -> None:
    errors = (
        KafkaError._TIMED_OUT,
        KafkaError._TIMED_OUT_QUEUE,
        KafkaError.NOT_COORDINATOR,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
    )
    consumer = FlakyConsumer(*errors)
    committed = read_committed_offsets(cast(Consumer, consumer), [TopicPartition("orders", 0)], time.monotonic() + 10)
    assert [(tp.topic, tp.partition, tp.offset) for tp in committed] == [("orders", 0, 7)]


def test_reading_committed_offsets_fails_on_other_errors_and_at_the_deadline() -> None:
    partitions = [TopicPartition("orders", 0)]
    with pytest.raises(KafkaException, match="GROUP_AUTHORIZATION_FAILED"):
        consumer = FlakyConsumer(KafkaError.GROUP_AUTHORIZATION_FAILED)
        read_committed_offsets(cast(Consumer, consumer), partitions, time.monotonic() + 10)
    with pytest.raises(TimeoutError, match="committed offsets"):
        consumer = FlakyConsumer(*[KafkaError._TIMED_OUT] * 100)
        read_committed_offsets(cast(Consumer, consumer), partitions, time.monotonic() + 0.3)
