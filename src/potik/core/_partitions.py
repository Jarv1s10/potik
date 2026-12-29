"""The assigned partitions, and the flow control that keeps each one's record buffer within its share."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import cast

import anyio
from confluent_kafka import KafkaError, KafkaException, Message, TopicPartition

from potik.core._partition import KeyedPartition, Partition
from potik.core.types import PartitionStatus

# The longest a fetch blocks for its first record, and the longest the poller waits before a fetch: for a resume while every partition is paused, then for full buffers to drain before pausing their partitions. So the poller fetches at least every 2 * POLL_TIMEOUT. It also bounds how long the poller takes to notice a shutdown, and to resume a paused partition while the others are idle.
POLL_TIMEOUT = 0.1
# The smallest share of max_buffered_bytes: one record batch of the Java producer's default size.
_MIN_SHARE = 16 * 1024
# The memory of a consumed record beyond its key and value: about 250 bytes of Python objects, and about 100 bytes of a typical `traceparent` header, which librdkafka keeps in C until something asks for it. Measuring headers would convert them to Python objects first.
_RECORD_OVERHEAD = 350
# The record size that a run assumes before its first fetch: librdkafka's largest by default, so the first fetch takes one record.
_FIRST_RECORD_BYTES = 1024 * 1024
# The most records that librdkafka's consume() takes in one call.
_MAX_FETCH = 1_000_000


def record_bytes(record: Message) -> int:
    """Return the memory that a fetched record takes, approximately."""
    return len(record) + len(record.key() or b"") + _RECORD_OVERHEAD


def _key(position: TopicPartition) -> TopicPartition:
    """Return `position` without its offset. Keys never carry one, because equality and hashing ignore it."""
    return TopicPartition(position.topic, position.partition)


def _status(partition: Partition, running: dict[int, float]) -> PartitionStatus:
    return PartitionStatus(
        topic=partition.topic,
        partition=partition.partition,
        buffered_records=partition.unstarted,
        running_handlers=len(running),
        is_paused=partition.paused,
        oldest_handler_started_at=next(iter(running.values()), None),
        failure=partition.failure,
    )


@dataclass(frozen=True, slots=True)
class Fetch:
    """What the poller does before its next fetch: pause and resume partitions, then block up to `timeout` for a record."""

    pause: list[TopicPartition]
    resume: list[TopicPartition]
    timeout: float


@dataclass(frozen=True, slots=True)
class Assigned:
    """The partitions that an assignment started, those to pause before the current fetch returns, and the rest, to resume.

    librdkafka keeps a partition's pause after its revocation, so a partition paused in an earlier assignment, e.g. stopped after a failure, would never fetch again.
    """

    partitions: list[Partition]
    pause: list[TopicPartition]
    resume: list[TopicPartition]


class Partitions:
    """The assigned partitions, and the flow control that keeps their buffers within `max_buffered_bytes`.

    The partitions of the topics in `max_concurrent_keys` run their records by key, and each topic's partitions share its number of slots, one per key in progress. The others run one record at a time.

    Each partition gets an equal share of the budget, at least 16KB, recomputed on every assignment change. A fetch takes about half a share: as many records as fit, at the mean size of the previous fetch's records. A partition's records arrive a record batch at a time, and pausing it drops the rest of a batch, which librdkafka then fetches again, so a share should hold at least one of its producers' batches. Before a fetch, a partition that holds more than the other half is paused, unless its running handlers drain the excess within the poll timeout. A paused partition resumes once its buffer drains to a quarter. A partition stopped after a handler failure or a fetch error stays paused, and drops records fetched before its pause took effect.

    It makes no client calls: the runtime applies each `Fetch`, and calls `assign` and `revoke` from the rebalance callbacks. Every method runs on the event loop, except `status()`, which any thread may call, and `fetch_size`, which the consumer thread reads during a fetch.
    """

    def __init__(
        self,
        max_buffered_bytes: int,
        *,
        stop_failed_partitions: bool = True,
        max_concurrent_keys: Mapping[str, int] | None = None,
    ) -> None:
        self._max_buffered_bytes = max_buffered_bytes
        self._stop_failed_partitions = stop_failed_partitions
        self._slots = {topic: anyio.Semaphore(limit) for topic, limit in (max_concurrent_keys or {}).items()}
        self._partitions: dict[TopicPartition, Partition] = {}
        self._fetch_bytes, _, _ = self._share()
        self._mean_record_bytes = _FIRST_RECORD_BYTES  # the mean size of the previous fetch's records
        self._revoked_this_fetch: set[TopicPartition] = set()  # during the current fetch
        self._full: list[Partition] = []  # buffers above their pause threshold after a fetch
        self._to_pause: list[Partition] = []  # stopped after a handler failure or a fetch error
        self._drained = anyio.Event()  # a buffer fell to its pause threshold
        self._to_resume: list[Partition] = []
        self._resume_requested = anyio.Event()
        self._fetching_idle = False  # every partition was paused when the current fetch started
        self._idle = False  # an idle fetch returned nothing, so only a resume can produce records

    @property
    def fetch_size(self) -> int:
        """The most records a fetch takes: as many as fit in half a partition's share, at the mean size of the previous fetch's records.

        A fetch exceeds half a share only when its records are larger than the previous fetch's, by at most librdkafka's prefetch queue. The share changes only in `assign` and `revoke`, which rebalance callbacks call inside a fetch, so the consumer thread reads it between them.
        """
        return min(_MAX_FETCH, max(1, self._fetch_bytes // self._mean_record_bytes))

    def assigned(self) -> list[Partition]:
        return list(self._partitions.values())

    def status(self) -> tuple[PartitionStatus, ...]:
        # Iterating a live dict, of partitions or of running calls, fails if the loop changes it meanwhile, even inside tuple() on free-threaded builds. dict.copy() is atomic on both.
        return tuple(_status(p, p.running.copy()) for p in self._partitions.copy().values())

    def assign(self, assignment: Iterable[TopicPartition]) -> Assigned:
        """Add a partition for each position. Raise `RuntimeError` if one is already assigned.

        A partition revoked earlier in the current fetch starts paused, because the fetch's batch may hold records of its old assignment. Its pause keeps records of the new assignment out of that batch (see `buffer`), and the next fetch resumes it. Every other partition is resumed, in case an earlier assignment paused it.
        """
        started: list[Partition] = []
        pause: list[TopicPartition] = []
        resume: list[TopicPartition] = []
        for position in assignment:
            key = _key(position)
            if key in self._partitions:
                raise RuntimeError(f"partition {key.topic}[{key.partition}] is already assigned")
            if (slots := self._slots.get(key.topic)) is None:
                partition = Partition(key, position.offset, self._on_drained, self._request_resume)
            else:
                stop_failed = self.stop_failed if self._stop_failed_partitions else None
                partition = KeyedPartition(
                    key, position.offset, self._on_drained, self._request_resume, slots, stop_failed
                )
            if key in self._revoked_this_fetch:
                partition.paused = True
                pause.append(key)
                self._request_resume(partition)
            else:
                resume.append(key)
            self._partitions[key] = partition
            started.append(partition)
        self._reshare()  # Also sets the new partitions' thresholds.
        return Assigned(started, pause, resume)

    def revoke(self, positions: Iterable[TopicPartition]) -> list[Partition]:
        """Remove the partitions at `positions`, and return those that were assigned."""
        removed = []
        for position in positions:
            key = _key(position)
            self._revoked_this_fetch.add(key)
            if (partition := self._partitions.pop(key, None)) is not None:
                removed.append(partition)
        self._reshare()
        return removed

    def stop_failed(self, partition: Partition, error: Exception) -> None:
        """Stop fetching `partition` after its handler failed with `error`. It is never resumed."""
        partition.failure = error
        if self._owns(partition) and not partition.paused:
            partition.paused = True
            self._to_pause.append(partition)

    async def next_fetch(self) -> Fetch:
        """Wait until the next fetch may start, and return what to pause and resume first.

        If the previous fetch found every partition paused and returned nothing, it first waits for a resume. Then it waits for full buffers whose handlers can drain the excess in time, and pauses those still full. Both waits together take at most the poll timeout.
        """
        deadline = anyio.current_time() + POLL_TIMEOUT
        if self._idle:
            self._idle = False
            with anyio.CancelScope(deadline=deadline):
                await self._resume_requested.wait()
        pause = await self._relieve(deadline)
        # Skip partitions revoked meanwhile. librdkafka would keep the pause until a later reassignment resumes it.
        pause += (partition.key for partition in self._to_pause if self._owns(partition))
        self._to_pause.clear()
        resume = []
        for partition in self._to_resume:
            if partition.paused and partition.failure is None and self._owns(partition):
                partition.paused = False
                resume.append(partition.key)
        self._to_resume.clear()
        self._resume_requested = anyio.Event()
        # With every partition paused, only a resume can produce records. Fetch for callbacks without blocking, and wait for a resume before the next fetch.
        self._fetching_idle = bool(self._partitions) and all(p.paused for p in self._partitions.values())
        self._revoked_this_fetch.clear()
        return Fetch(pause, resume, 0 if self._fetching_idle else POLL_TIMEOUT)

    def buffer(self, records: list[Message]) -> tuple[list[Partition], list[Partition]]:
        """Append a fetch's records to their partitions' buffers. Return the partitions that a fetch error stopped, and those whose `next_offset` moved to their end, to commit.

        librdkafka retries transient errors itself, e.g. leader changes and unknown topics, so a record carries only an error that needs an operator: an unauthorized topic, a position out of range or truncated, an unreadable record, or a fatal error. One of an assigned partition stops it, like a handler failure, because a restart would meet it again. Its records fetched before the error stay buffered, and those after it are dropped.

        Raises:
            KafkaException: If a record carries an error of no assigned partition, or stopping failed partitions is off.
            RuntimeError: If a record belongs to an unassigned partition.
        """
        self._idle = self._fetching_idle and not records
        partitions = self._partitions
        touched: set[Partition] = set()
        stopped: list[Partition] = []
        ended: list[Partition] = []
        topic = ""
        partition_id = -1
        buffered: Partition | None = None
        fetched_bytes = fetched = 0
        for record in records:
            if (error := record.error()) is not None:
                self._take_error(record, error, stopped, ended)
                partition_id = -1  # The error may have stopped the partition, so look it up again.
                continue
            # Records without an error always have both.
            record_topic, record_partition = cast(str, record.topic()), cast(int, record.partition())
            if record_partition != partition_id or record_topic != topic:
                topic, partition_id = record_topic, record_partition
                key = TopicPartition(topic, partition_id)
                if key in self._revoked_this_fetch:
                    # The record was fetched before this fetch revoked its partition. A reassignment stays paused until the next fetch (see assign), so this batch holds none of its records.
                    buffered = None
                elif (partition := partitions.get(key)) is None:
                    raise RuntimeError(f"fetched a record of unassigned partition {topic}[{partition_id}]")
                elif partition.failure is not None:
                    buffered = None  # Fetched before the stopped partition was paused.
                else:
                    buffered = partition
                    touched.add(partition)
            if buffered is not None:
                size = record_bytes(record)
                buffered.records.append(record)
                buffered.sizes.append(size)
                buffered.buffered_bytes += size
                fetched_bytes += size
                fetched += 1
        if fetched:
            self._mean_record_bytes = max(1, fetched_bytes // fetched)
        for partition in touched:
            partition.wake()
            if partition.buffered_bytes > partition.pause_above:
                self._full.append(partition)
        return stopped, ended

    def _take_error(self, record: Message, error: KafkaError, stopped: list[Partition], ended: list[Partition]) -> None:
        """Note the end of a partition, or stop the partition that `error` names, and add it to `ended` or `stopped`."""
        failure = KafkaException(error)
        if (topic := record.topic()) is None or (partition_id := record.partition()) is None:
            raise failure
        key = TopicPartition(topic, partition_id)
        if key in self._revoked_this_fetch:
            return  # Of the partition's revoked assignment.
        partition = self._partitions.get(key)
        if error.code() == KafkaError._PARTITION_EOF:
            if partition is not None and partition.reach_end(cast(int, record.offset())):
                ended.append(partition)
            return
        failure.add_note(f"fetching {topic}[{partition_id}]")
        if partition is None or not self._stop_failed_partitions:
            raise failure
        if partition.failure is None:
            self.stop_failed(partition, failure)
            stopped.append(partition)

    async def _relieve(self, deadline: float) -> list[TopicPartition]:
        """Return the partitions to pause, whose buffers stay above their pause threshold.

        Pausing discards the partition's prefetched records, and resuming waits for a new fetch. So it waits until `deadline` instead for a partition whose handler can drain the excess within the poll timeout. A fast handler usually falls behind because the committer is busy.
        """
        full, self._full = self._full, []
        draining = [p for p in full if self._drain_seconds(p) <= POLL_TIMEOUT]
        with anyio.CancelScope(deadline=deadline):
            while any(partition.buffered_bytes > partition.pause_above for partition in draining):
                self._drained = anyio.Event()
                await self._drained.wait()
        pause = []
        for partition in full:
            if not partition.paused and partition.buffered_bytes > partition.pause_above and self._owns(partition):
                partition.paused = True
                pause.append(partition.key)
        return pause

    def _drain_seconds(self, partition: Partition) -> float:
        """Return about how long the partition's running handlers take to drain its buffer to its pause threshold."""
        excess_records = max(0, partition.buffered_bytes - partition.pause_above) / self._mean_record_bytes
        return excess_records * partition.handler_seconds / max(1, len(partition.running))

    def _owns(self, partition: Partition) -> bool:
        """Return whether `partition` is its key's current assignment."""
        return self._partitions.get(partition.key) is partition

    def _on_drained(self) -> None:
        self._drained.set()

    def _request_resume(self, partition: Partition) -> None:
        self._to_resume.append(partition)
        self._resume_requested.set()

    def _share(self) -> tuple[int, int, int]:
        """Split a partition's share of `max_buffered_bytes` into the fetch bytes and the pause and resume thresholds.

        A fetch takes about half a share. Before fetching, a partition above the other half is paused or drained, so a buffer exceeds its share only by a fetch's excess.
        """
        share = max(_MIN_SHARE, self._max_buffered_bytes // max(1, len(self._partitions)))
        fetch = (share + 1) // 2
        pause_above = share - fetch
        return fetch, pause_above, pause_above // 2

    def _reshare(self) -> None:
        self._fetch_bytes, pause_above, resume_at = self._share()
        for partition in self._partitions.values():
            partition.pause_above, partition.resume_at = pause_above, resume_at
            if not partition.paused and partition.buffered_bytes > pause_above:
                self._full.append(partition)  # The share shrank. Pause or drain it before fetching.
            elif partition.paused and partition.failure is None and partition.buffered_bytes <= resume_at:
                self._request_resume(partition)  # The share grew, so it may already be at or below resume_at.
