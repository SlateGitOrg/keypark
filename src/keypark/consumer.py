"""Consumers for the ADT feed.

:class:`ConsumerBase` holds what every consumer shares: parse, call the handler, classify the
failure, schedule a retry or dead-letter. :class:`ParkingConsumer` adds the per-key parking lot
and the low-water-mark commit.
"""

import random
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass

from keypark.clock import SimClock
from keypark.dlq import OPEN, REPLAYING, SKIPPED, DeadLetterQueue
from keypark.errors import DependencyError, PoisonError, TransientError
from keypark.hl7 import AdtMessage, ParseError, parse_adt
from keypark.log import PartitionedLog, Record
from keypark.policy import RetryPolicy

Handler = Callable[[AdtMessage, float], object]

APPLIED = "applied"
RETRY = "retry"
DEAD = "dead"


@dataclass
class Entry:
    """One message the consumer is working on."""

    record: Record
    message: AdtMessage | None = None
    attempts: int = 0
    due: float = 0.0


@dataclass(frozen=True)
class RetryEvent:
    control_id: str
    attempt: int
    kind: str
    delay: float


class ConsumerBase:
    def __init__(
        self,
        log: PartitionedLog,
        handler: Handler,
        clock: SimClock,
        dlq: DeadLetterQueue,
        policy: RetryPolicy,
        rng: random.Random,
    ) -> None:
        self.log = log
        self.handler = handler
        self.clock = clock
        self.dlq = dlq
        self.policy = policy
        self.rng = rng
        # A restart starts from the committed offsets; replays that were in flight go back to
        # the operator because the consumer's memory of them is gone.
        dlq.reopen_replaying()
        self.position = list(log.committed)
        self.applied: set[str] = set()
        self.consumed: set[str] = set()
        self.retry_log: list[RetryEvent] = []
        self.handler_calls = 0

    # -- shared mechanics ---------------------------------------------------------------

    def _attempt(self, entry: Entry, now: float) -> str:
        """One delivery of ``entry`` to the handler: APPLIED, RETRY (``entry.due`` is set)
        or DEAD (the message is in the dead-letter queue)."""
        entry.attempts += 1
        try:
            if entry.message is None:
                entry.message = parse_adt(entry.record.value)
            self.handler_calls += 1
            self.handler(entry.message, now)
        except ParseError as exc:
            self._dead_letter(entry, now, PoisonError.kind, str(exc))
            return DEAD
        except PoisonError as exc:
            self._dead_letter(entry, now, PoisonError.kind, str(exc))
            return DEAD
        except (TransientError, DependencyError) as exc:
            if self.policy.exhausted(entry.attempts):
                self._dead_letter(entry, now, exc.kind, f"{type(exc).__name__}: {exc}")
                return DEAD
            delay = self.policy.delay(exc.kind, entry.attempts - 1, self.rng)
            entry.due = now + delay
            self.retry_log.append(
                RetryEvent(entry.record.control_id, entry.attempts, exc.kind, delay)
            )
            return RETRY
        cid = entry.record.control_id
        self.applied.add(cid)
        if self.dlq.status(cid) == REPLAYING:
            self.dlq.mark_resolved(cid)
        return APPLIED

    def _dead_letter(self, entry: Entry, now: float, error_class: str, reason: str) -> None:
        self.dlq.add(
            entry.record,
            error_class=error_class,
            reason=reason,
            attempts=entry.attempts,
            now=now,
        )

    def _already_dead_lettered(self, record: Record) -> bool:
        """A redelivered record the dead-letter queue already holds is not delivered again."""
        return self.dlq.status(record.control_id) in (OPEN, REPLAYING, SKIPPED)

    # -- interface ----------------------------------------------------------------------

    def poll(self) -> None:
        raise NotImplementedError

    def next_wakeup(self) -> float | None:
        """The earliest time at which :meth:`poll` has something to do."""
        raise NotImplementedError

    def replay(self, control_id: str) -> None:
        raise NotImplementedError

    def skip(self, control_id: str) -> None:
        raise NotImplementedError


class _Lane:
    """A key whose head message is failing or dead-lettered; later messages queue behind it."""

    __slots__ = ("head", "queue", "state")

    def __init__(self, head: Entry, state: str) -> None:
        self.head = head
        self.state = state  # "retrying", "replaying" or "dead"
        self.queue: deque[Entry] = deque()


class ParkingConsumer(ConsumerBase):
    """Per-key ordered processing. A failing message parks its key, not the partition.

    * A message whose key has a failing or dead-lettered head waits in that key's lane.
    * Retries use :class:`RetryPolicy`; after ``max_attempts`` the head is dead-lettered and
      the key stays parked until an operator replays or skips it.
    * The committed offset is the smallest offset of any retrying or parked message, or the
      read position when there is none. Dead-lettered messages are durable in the queue, so
      the commit may pass them, and a restart rebuilds their lanes from the queue.
    """

    def __init__(
        self,
        log: PartitionedLog,
        handler: Handler,
        clock: SimClock,
        dlq: DeadLetterQueue,
        policy: RetryPolicy,
        rng: random.Random,
    ) -> None:
        super().__init__(log, handler, clock, dlq, policy, rng)
        self.lanes: dict[str, _Lane] = {}
        self.unfinished: list[set[int]] = [set() for _ in range(self.log.partitions)]
        for entry in self.dlq.pending():
            self.lanes[entry.record.key] = _Lane(
                Entry(entry.record, attempts=entry.attempts), "dead"
            )
            self.consumed.add(entry.control_id)

    # -- polling ------------------------------------------------------------------------

    def poll(self) -> None:
        now = self.clock.now()
        for partition in range(self.log.partitions):
            for record in self.log.fetch(partition, self.position[partition], until=now):
                self.position[partition] = record.offset + 1
                self._deliver(record, now)
        self._run_due(now)
        self._commit()

    def _deliver(self, record: Record, now: float) -> None:
        self.consumed.add(record.control_id)
        if self._already_dead_lettered(record):
            return
        entry = Entry(record)
        self.unfinished[record.partition].add(record.offset)
        lane = self.lanes.get(record.key)
        if lane is not None:
            lane.queue.append(entry)
            return
        outcome = self._attempt(entry, now)
        if outcome == APPLIED:
            self.unfinished[record.partition].discard(record.offset)
        elif outcome == RETRY:
            self.lanes[record.key] = _Lane(entry, "retrying")
        else:
            self.unfinished[record.partition].discard(record.offset)
            self.lanes[record.key] = _Lane(entry, "dead")

    def _run_due(self, now: float) -> None:
        due = sorted(
            (lane.head.due, lane.head.record.seq, key)
            for key, lane in self.lanes.items()
            if lane.state != "dead" and lane.head.due <= now
        )
        for _, _, key in due:
            lane = self.lanes[key]
            outcome = self._attempt(lane.head, now)
            if outcome == RETRY:
                continue
            record = lane.head.record
            self.unfinished[record.partition].discard(record.offset)
            if outcome == DEAD:
                lane.state = "dead"
            else:
                self._drain(key, lane, now)

    def _drain(self, key: str, lane: _Lane, now: float) -> None:
        """The head is done: work through the parked messages in order until one fails."""
        while lane.queue:
            entry = lane.queue.popleft()
            outcome = self._attempt(entry, now)
            if outcome == APPLIED:
                self.unfinished[entry.record.partition].discard(entry.record.offset)
                continue
            lane.head = entry
            if outcome == RETRY:
                lane.state = "retrying"
            else:
                self.unfinished[entry.record.partition].discard(entry.record.offset)
                lane.state = "dead"
            return
        del self.lanes[key]

    def _commit(self) -> None:
        for partition, offsets in enumerate(self.unfinished):
            low = min(offsets) if offsets else self.position[partition]
            if low > self.log.committed[partition]:
                self.log.commit(partition, low)

    def next_wakeup(self) -> float | None:
        """The earliest time at which :meth:`poll` has something to do."""
        times = [lane.head.due for lane in self.lanes.values() if lane.state != "dead"]
        for partition in range(self.log.partitions):
            arrival = self.log.arrival_at(partition, self.position[partition])
            if arrival is not None:
                times.append(arrival)
        return min(times) if times else None

    # -- operator actions ---------------------------------------------------------------

    def replay(self, control_id: str) -> None:
        """Try a dead-lettered message again from scratch; its key stays parked until it works."""
        entry = self.dlq.get(control_id)
        lane = self.lanes.get(entry.record.key)
        if entry.status != OPEN or lane is None or lane.state != "dead":
            raise ValueError(f"{control_id} is not waiting in the dead-letter queue")
        self.dlq.mark_replaying(control_id)
        lane.head = Entry(entry.record, due=self.clock.now())
        lane.state = "replaying"

    def skip(self, control_id: str) -> None:
        """Give up on a dead-lettered message and release the messages parked behind it."""
        entry = self.dlq.get(control_id)
        lane = self.lanes.get(entry.record.key)
        if entry.status != OPEN or lane is None or lane.state != "dead":
            raise ValueError(f"{control_id} is not waiting in the dead-letter queue")
        self.dlq.mark_skipped(control_id)
        self._drain(entry.record.key, lane, self.clock.now())
        self._commit()

    # -- introspection (used by the invariant checks) -----------------------------------

    def snapshot(self) -> dict[str, set[str]]:
        """Where every consumed message is: applied, retrying, parked or dead-lettered."""
        retrying = {
            lane.head.record.control_id for lane in self.lanes.values() if lane.state == "retrying"
        }
        parked = {e.record.control_id for lane in self.lanes.values() for e in lane.queue}
        dead = {cid for cid in self.consumed if self.dlq.status(cid) in (OPEN, REPLAYING, SKIPPED)}
        return {
            "applied": set(self.applied) - dead,
            "retrying": retrying,
            "parked": parked,
            "dead": dead,
        }

    def unfinished_offsets(self) -> list[set[int]]:
        return [set(offsets) for offsets in self.unfinished]
