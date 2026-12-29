"""One assigned partition: its record buffer, and the order that its records run in."""

import math
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

import anyio
import anyio.lowlevel
from confluent_kafka import TopicPartition

from potik.core.errors import UnexpectedCancellationError
from potik.core.types import ConsumerRecord, ProducerRecord, RecordHandler

if TYPE_CHECKING:
    from potik.core._committer import Committer


def cancel_requested() -> bool:
    """Return whether a cancel scope around the current code is cancelled, so a cancellation raised here is potik's own."""
    return anyio.current_effective_deadline() == -math.inf


class Partition:
    """One assignment of a partition: its buffered records, which it handles one at a time, in offset order.

    `Partitions` sets the two thresholds, in bytes, and decides when to pause and resume. A record counts toward the buffer from its fetch until it goes to the committer, so running and waiting records fill the buffer too. Handing a record over reports when the buffer drains to `pause_above`, because the poller may be waiting to fetch more. While the partition is paused, it also reports when the buffer drains to `resume_at`.

    `finish()` lets the running handlers finish, and `cancel()` cancels them. Either way, the records that have not started are dropped, and they replay from the committed offset. A record whose handler returned goes to the committer even if the cancellation comes after, e.g. while it waits for room in the batch, unless it waits for an earlier record that never finishes.
    """

    def __init__(
        self,
        key: TopicPartition,
        start: int,
        on_drained: Callable[[], None],
        request_resume: Callable[["Partition"], None],
    ) -> None:
        self.key = key
        self.topic: str = key.topic
        self.partition: int = key.partition
        self.records: deque[ConsumerRecord] = deque()
        self.sizes: deque[int] = deque()  # each buffered record's bytes, sized once when fetched
        self.buffered_bytes = 0  # of the records that have not gone to the committer yet
        self.next_offset = start  # the last offset that went to the committer, or the start position
        self._end = 0  # the last end of the partition that a fetch reached
        self.running: dict[int, float] = {}  # offset -> monotonic start of each running handler call, oldest first
        self.paused = False
        self.failure: Exception | None = None  # set when stopped after a handler failure or a fetch error
        # The moving average of handler call durations, in seconds. It starts long, so the poller pauses a new partition instead of waiting for it.
        self.handler_seconds = 1.0
        self.pause_above = self.resume_at = 0  # set by Partitions before any record is fetched
        self.done = anyio.Event()
        self._finishing = False
        self._on_drained = on_drained
        self._request_resume = request_resume
        self._wakeup = anyio.Event()
        self._scope = anyio.CancelScope()

    @property
    def unstarted(self) -> int:
        """The number of fetched records whose handler call has not started. Any thread may read it."""
        return len(self.records)

    def reach_end(self, offset: int) -> bool:
        """Note that a fetch reached the partition's end at `offset`, and return whether to commit `offset` now.

        The end is past the last record's next offset if transaction markers or aborted records follow it. While fetched records have not gone to the committer, the last of them takes the end as its next offset instead.
        """
        if self.failure is not None:
            return False  # The end is past the failed or unreadable record, which must not be skipped.
        self._end = offset
        if self.buffered_bytes or offset <= self.next_offset:
            return False
        self.next_offset = offset
        return True

    def _hand_over(self, committer: "Committer", offset: int, size: int, outputs: Sequence[ProducerRecord]) -> None:
        """Hand the handled record at `offset`, whose earlier records have all been handed over, to the committer."""
        self.next_offset = offset + 1
        if self.buffered_bytes == size:  # Nothing fetched is left. After finish(), which drops records, it is 0.
            self.next_offset = max(self.next_offset, self._end)
        committer.add((self.topic, self.partition), self.next_offset, outputs)
        self.release(size)

    def take(self) -> tuple[ConsumerRecord, int]:
        """Remove and return the next buffered record and its size. It counts toward the buffer until `release()`."""
        return self.records.popleft(), self.sizes.popleft()

    def release(self, size: int) -> None:
        """Stop counting a record that went to the committer, and report the threshold the buffer drains to, if any."""
        if self._finishing:
            return  # finish() dropped the count with the buffered records.
        before = self.buffered_bytes
        self.buffered_bytes = after = before - size
        if after <= self.pause_above < before:
            self._on_drained()
        if after <= self.resume_at < before and self.paused:
            self._request_resume(self)

    def wake(self) -> None:
        self._wakeup.set()

    def finish(self) -> None:
        self._finishing = True
        self._clear()
        self._wakeup.set()

    def cancel(self) -> None:
        self._scope.cancel()

    async def run(self, handler: RecordHandler, committer: "Committer") -> None:
        """Handle buffered records until finished or cancelled, and hand each one's outputs to `committer`.

        Raises:
            Exception: The failure of the lowest failed record.
        """
        try:
            with self._scope:
                await self._handle_records(handler, committer)
        finally:
            self._clear()
            self.done.set()

    async def _handle_records(self, handler: RecordHandler, committer: "Committer") -> None:
        handled = 0
        while (taken := await self._next()) is not None:
            record, size = taken
            outputs = await self._call(handler, record)
            try:
                if committer.full:
                    await committer.wait_space()
            finally:
                # Also when cancelled meanwhile. A revoked or draining partition stays assigned until its flush commits the record. After a run failure, the stopped committer commits nothing.
                self._hand_over(committer, cast(int, record.offset()), size, outputs)
            if self._scope.cancel_called:
                return  # The handler swallowed its cancellation. Start no other record.
            handled += 1
            if handled % 64 == 0:
                # Handlers that never suspend must not starve the poller.
                await anyio.lowlevel.checkpoint()

    async def _call(self, handler: RecordHandler, record: ConsumerRecord) -> Sequence[ProducerRecord]:
        offset = cast(int, record.offset())
        self.running[offset] = started = time.monotonic()
        try:
            outputs = await handler(record)
        except anyio.get_cancelled_exc_class() as exc:
            if cancel_requested():
                raise
            # Raised as it is, it would end this partition's task without a failure.
            raise UnexpectedCancellationError(
                "the handler call raised a cancellation that potik did not request"
            ) from exc
        finally:
            del self.running[offset]
        self.handler_seconds += (time.monotonic() - started - self.handler_seconds) / 8
        return outputs

    def _clear(self) -> None:
        """Drop the records that have not started."""
        self.records.clear()
        self.sizes.clear()
        self.buffered_bytes = 0

    async def _next(self) -> tuple[ConsumerRecord, int] | None:
        """Wait for the next record and its size, or return None once finishing."""
        while not self._finishing:
            if self.records:
                return self.take()
            self._wakeup = anyio.Event()
            await self._wakeup.wait()
        return None


@dataclass(slots=True, eq=False)
class _DispatchedRecord:
    """A record of a `KeyedPartition`, from its dispatch until it goes to the committer."""

    record: ConsumerRecord
    offset: int
    size: int
    outputs: Sequence[ProducerRecord] | None = None  # set once its handler returned
    scope: anyio.CancelScope | None = None  # set once its handler call started


class KeyedPartition(Partition):
    """A partition that runs records of different keys concurrently, and each key's records in offset order.

    One task per key in progress drains that key's records, and a record of an idle key starts once it gets one of `slots`, which the topic's partitions share. A record that finishes before an earlier record of the partition waits for it, with its outputs, so that the committer gets the records in offset order, and a committed offset never skips an unfinished record.

    A handler failure stops the partition at the lowest failed record, through `stop_failed`, at once. It starts no record above it, and cancels the running ones above it. The records below it still run, so that every record before the failed one commits, and then `run()` raises the failure. Without `stop_failed`, the failure fails the run, so it cancels every record at once.
    """

    def __init__(
        self,
        key: TopicPartition,
        start: int,
        on_drained: Callable[[], None],
        request_resume: Callable[[Partition], None],
        slots: anyio.Semaphore,
        stop_failed: Callable[[Partition, Exception], None] | None,
    ) -> None:
        super().__init__(key, start, on_drained, request_resume)
        self._slots = slots
        self._stop_failed = stop_failed  # None if a failure fails the run
        self._keys: dict[bytes | None, deque[_DispatchedRecord]] = {}  # the keys in progress, and their waiting records
        self._queued = 0  # dispatched records that wait for a slot, or for their turn in their key
        self._dispatched: deque[_DispatchedRecord] = deque()  # not yet with the committer, in offset order
        self._handing_over = False  # a key's task is handing records to the committer
        self._failed: tuple[_DispatchedRecord, Exception] | None = None  # the lowest failed record, and its failure
        self._dispatching = anyio.CancelScope()

    @property
    def unstarted(self) -> int:
        return len(self.records) + self._queued

    def finish(self) -> None:
        super().finish()
        self._dispatching.cancel()

    def _clear(self) -> None:
        super()._clear()
        for queue in self._keys.values():
            self._queued -= len(queue)
            queue.clear()

    async def _handle_records(self, handler: RecordHandler, committer: "Committer") -> None:
        """Dispatch the buffered records in offset order: each to its key's task, or to a new one once it gets a slot."""
        try:
            async with anyio.create_task_group() as tasks:
                with self._dispatching:  # cancelled by finish() and by a failure
                    while (taken := await self._next()) is not None:
                        record, size = taken
                        pending = _DispatchedRecord(record, cast(int, record.offset()), size)
                        self._dispatched.append(pending)
                        key = record.key()
                        if (queue := self._keys.get(key)) is not None:
                            queue.append(pending)
                            self._queued += 1
                            continue
                        self._queued += 1  # It waits for a slot.
                        try:
                            await self._slots.acquire()
                        finally:
                            self._queued -= 1
                        self._keys[key] = deque()
                        tasks.start_soon(self._run_key, key, pending, handler, committer)
        finally:
            self._dispatched.clear()
            if self._failed is not None:
                # Also when cancelled meanwhile, so that a revocation or shutdown does not hide the failure.
                raise self._failed[1]

    async def _run_key(
        self,
        key: bytes | None,
        pending: _DispatchedRecord,
        handler: RecordHandler,
        committer: "Committer",
    ) -> None:
        """Handle the records of `key`, from `pending` on, until none waits, and then give up the key's slot.

        While other keys wait for a slot, it gives up its slot after each record and waits for its turn again, so that a key with a backlog, e.g. the only key of a partition, does not starve the topic's other partitions.
        """
        queue, slots = self._keys[key], self._slots
        holding = True
        handled = 0
        try:
            while await self._handle(pending, handler, committer):
                if queue and slots.statistics().tasks_waiting:
                    holding = False
                    slots.release()
                    await slots.acquire()
                    holding = True
                elif (handled := handled + 1) % 64 == 0:
                    await anyio.lowlevel.checkpoint()  # See Partition._handle_records.
                if not queue:
                    return
                pending = queue.popleft()
                self._queued -= 1
        finally:
            del self._keys[key]
            self._queued -= len(queue)  # After a failure or finish(), which leave them unstarted.
            if holding:
                slots.release()

    async def _handle(self, pending: _DispatchedRecord, handler: RecordHandler, committer: "Committer") -> bool:
        """Handle one record of a key, unless it may not start, and return whether it was handled."""
        # Checked here, right before the call, because a failure or finish() may come while a record waits for a slot or for its task's first step.
        if self._finishing or self._scope.cancel_called:
            return False
        if self._failed is not None and (self._stop_failed is None or pending.offset > self._failed[0].offset):
            return False
        with anyio.CancelScope() as scope:
            pending.scope = scope
            try:
                outputs = await self._call(handler, pending.record)
            except Exception as error:  # noqa: BLE001 -- run() raises the lowest failure once the others stop
                self._fail(pending, error)
                return False
        if scope.cancel_called:
            return False  # Above a failed record, so it never commits.
        pending.outputs = outputs
        await self._hand_over_handled(committer)
        return True

    async def _hand_over_handled(self, committer: "Committer") -> None:
        """Hand the handled records at the head of the dispatched ones to the committer, in offset order.

        One task at a time hands them over, and it also hands over those that other tasks finish meanwhile.
        """
        if self._handing_over:
            return
        self._handing_over = True
        dispatched = self._dispatched
        try:
            while dispatched and dispatched[0].outputs is not None:
                if committer.full:
                    await committer.wait_space()
                self._hand_over_first(committer)
        finally:
            # Also when cancelled meanwhile (see Partition._handle_records).
            while dispatched and dispatched[0].outputs is not None:
                self._hand_over_first(committer)
            self._handing_over = False

    def _hand_over_first(self, committer: "Committer") -> None:
        pending = self._dispatched.popleft()
        self._hand_over(committer, pending.offset, pending.size, cast(Sequence[ProducerRecord], pending.outputs))

    def _fail(self, pending: _DispatchedRecord, error: Exception) -> None:
        """Stop the partition at `pending`, unless a lower record failed: dispatch nothing, and cancel the records above it.

        If the failure fails the run, it cancels the records below it too, and keeps the first failure, because later ones may answer the cancellation.
        """
        if self._failed is not None and (self._stop_failed is None or self._failed[0].offset < pending.offset):
            return
        self._failed = (pending, error)
        self._dispatching.cancel()
        below = -1 if self._stop_failed is None else pending.offset
        for other in self._dispatched:
            if other.offset > below and other.scope is not None:
                other.scope.cancel()
        if self._stop_failed is not None:
            self._stop_failed(self, error)  # Pause it now, since the records below it may run for long.
