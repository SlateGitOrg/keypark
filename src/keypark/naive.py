"""The two consumers most pipelines ship: they handle one partition head-first.

Both keep a partition strictly sequential: while the head message is being retried nothing
behind it moves. They differ in what they do when retries run out.
"""

import random
from dataclasses import replace

from keypark.clock import SimClock
from keypark.consumer import RETRY, ConsumerBase, Entry, Handler
from keypark.dlq import OPEN, DeadLetterQueue
from keypark.log import PartitionedLog
from keypark.policy import RetryPolicy


class _HeadOfLineConsumer(ConsumerBase):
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
        self.current: list[Entry | None] = [None] * log.partitions
        self.replays: list[Entry] = []

    def poll(self) -> None:
        now = self.clock.now()
        self._run_replays(now)
        for partition in range(self.log.partitions):
            self._poll_partition(partition, now)

    def _poll_partition(self, partition: int, now: float) -> None:
        while True:
            entry = self.current[partition]
            if entry is not None:
                if entry.due > now:
                    return
                if self._attempt(entry, now) == RETRY:
                    return
                self.current[partition] = None
                self.log.commit(partition, self.position[partition])
            records = self.log.fetch(partition, self.position[partition], until=now, limit=1)
            if not records:
                return
            record = records[0]
            self.position[partition] = record.offset + 1
            self.consumed.add(record.control_id)
            if self._already_dead_lettered(record):
                self.log.commit(partition, self.position[partition])
                continue
            entry = Entry(record)
            if self._attempt(entry, now) == RETRY:
                self.current[partition] = entry
                return
            self.log.commit(partition, self.position[partition])

    def _run_replays(self, now: float) -> None:
        for entry in list(self.replays):
            if entry.due <= now and self._attempt(entry, now) != RETRY:
                self.replays.remove(entry)

    def next_wakeup(self) -> float | None:
        times = [e.due for e in self.replays]
        for partition, entry in enumerate(self.current):
            if entry is not None:  # a blocked partition only wakes for its own retry
                times.append(entry.due)
                continue
            arrival = self.log.arrival_at(partition, self.position[partition])
            if arrival is not None:
                times.append(arrival)
        return min(times) if times else None

    def replay(self, control_id: str) -> None:
        entry = self.dlq.get(control_id)
        if entry.status != OPEN:
            raise ValueError(f"{control_id} is not waiting in the dead-letter queue")
        self.dlq.mark_replaying(control_id)
        self.replays.append(Entry(entry.record, due=self.clock.now()))

    def skip(self, control_id: str) -> None:
        self.dlq.mark_skipped(control_id)


class BlockingConsumer(_HeadOfLineConsumer):
    """Retries a transient or dependency failure until it works, blocking the partition.
    Poison messages are dead-lettered at once."""

    def __init__(
        self,
        log: PartitionedLog,
        handler: Handler,
        clock: SimClock,
        dlq: DeadLetterQueue,
        policy: RetryPolicy,
        rng: random.Random,
    ) -> None:
        super().__init__(log, handler, clock, dlq, replace(policy, max_attempts=None), rng)


class SkipToDlqConsumer(_HeadOfLineConsumer):
    """Retries ``attempts`` times, dead-letters the message and carries on with the next one."""

    def __init__(
        self,
        log: PartitionedLog,
        handler: Handler,
        clock: SimClock,
        dlq: DeadLetterQueue,
        policy: RetryPolicy,
        rng: random.Random,
        attempts: int = 5,
    ) -> None:
        super().__init__(log, handler, clock, dlq, replace(policy, max_attempts=attempts), rng)
