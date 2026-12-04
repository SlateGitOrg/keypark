"""Hypothesis stateful tests: random feeds, fault schedules, crash points and operator actions.

Invariants checked after every step:
  1. per-patient application order equals feed order (skipped messages removed);
  2. every consumed message is in exactly one of applied, retrying, parked, dead-lettered;
  3. the committed offset never passes a message that is neither applied nor durably
     dead-lettered;
and at the end of every run:
  4. after a drain (with crashes along the way) the bed state equals the fault-free state.
"""

from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import (
    RuleBasedStateMachine,
    initialize,
    invariant,
    precondition,
    rule,
)

from keypark.beds import BedService, FailureSchedule
from keypark.hl7 import parse_adt
from keypark.policy import RetryPolicy

from .conftest import Rig

PATIENTS = ["P0", "P1", "P2", "P3"]
TRIGGERS = ["A01", "A02", "A03", "A08", "A11"]
BROKEN = "MSH|^~\\&|EHR|X|B|X|20261105080000||ADT^A08|{cid}|P|2.5\rEVN|A08|20261105080000\rPID|1"


class FeedMachine(RuleBasedStateMachine):
    @initialize(
        seed=st.integers(0, 50),
        rate=st.sampled_from([0.0, 0.3, 0.8]),
        failures=st.integers(1, 3),
        outage=st.sampled_from([0.0, 40.0, 500.0]),
    )
    def setup(self, seed, rate, failures, outage):
        schedule = FailureSchedule(
            seed=seed,
            transient_rate=rate,
            max_failures=failures,
            unmapped_until={"ICU-B": outage},
        )
        policy = RetryPolicy(base=1.0, cap=8.0, dependency_cap=20.0, max_attempts=4)
        self.rig = Rig(schedule, policy)
        self.feed: dict[str, list[str]] = {p: [] for p in PATIENTS}
        self.malformed: set[str] = set()
        self.skipped: set[str] = set()

    @rule(
        patient=st.sampled_from(PATIENTS),
        trigger=st.sampled_from(TRIGGERS),
        unit=st.sampled_from(["MED-1", "ICU-B"]),
    )
    def send(self, patient, trigger, unit):
        self.feed[patient].append(self.rig.send(patient, trigger, unit))
        self.rig.consumer.poll()

    @rule(patient=st.sampled_from(PATIENTS))
    def send_malformed(self, patient):
        cid = f"M{self.rig.count + 1:04d}"
        self.feed[patient].append(self.rig.send(patient, "A08", raw=BROKEN.format(cid=cid)))
        self.malformed.add(cid)
        self.rig.consumer.poll()

    @rule(seconds=st.sampled_from([0, 1, 5, 30, 200, 1000]))
    def advance(self, seconds):
        target = self.rig.clock.now() + seconds
        while True:
            wake = self.rig.consumer.next_wakeup()
            if wake is None or wake > target:
                break
            self.rig.at(max(wake, self.rig.clock.now()))
        self.rig.at(target)

    @rule()
    def crash_and_restart(self):
        self.rig.consumer = self.rig.new_consumer()
        self.rig.consumer.poll()

    @precondition(lambda self: self.rig.dlq.pending())
    @rule(pick=st.integers(0, 100))
    def replay(self, pick):
        pending = self.rig.dlq.pending()
        self.rig.consumer.replay(pending[pick % len(pending)].control_id)
        self.rig.consumer.poll()

    @precondition(lambda self: self.rig.dlq.pending())
    @rule(pick=st.integers(0, 100))
    def skip(self, pick):
        pending = self.rig.dlq.pending()
        cid = pending[pick % len(pending)].control_id
        self.rig.consumer.skip(cid)
        self.skipped.add(cid)

    # -- invariants ---------------------------------------------------------------------

    @invariant()
    def order_equals_feed_order(self):
        for patient, sent in self.feed.items():
            applied = [e.control_id for e in self.rig.service.ledger if e.patient_id == patient]
            expected = [c for c in sent if c not in self.skipped]
            assert applied == expected[: len(applied)], (patient, applied, expected)

    @invariant()
    def every_consumed_message_is_in_exactly_one_state(self):
        groups = list(self.rig.consumer.snapshot().values())
        union = set().union(*groups)
        assert sum(len(g) for g in groups) == len(union), "a message is in two states"
        assert union == self.rig.consumer.consumed

    @invariant()
    def committed_offset_never_passes_unsettled_work(self):
        # Judged only from the log, the bed service and the dead-letter queue, never from the
        # consumer's own bookkeeping: every message below the committed offset is either applied
        # by the service or durably held by the dead-letter queue.
        rig = self.rig
        for partition, committed in enumerate(rig.log.committed):
            for record in rig.log.fetch(partition, 0, until=float("inf"))[:committed]:
                cid = record.control_id
                assert rig.service.has_applied(cid) or cid in rig.dlq, cid

    # -- end of run ---------------------------------------------------------------------

    def teardown(self):
        rig = self.rig
        rig.clock.set(max(rig.clock.now(), 1e6))
        for _ in range(12):
            rig.settle()
            pending = rig.dlq.pending()
            if not pending and rig.consumer.next_wakeup() is None:
                break
            for entry in pending:
                if entry.control_id in self.malformed:
                    rig.consumer.skip(entry.control_id)
                    self.skipped.add(entry.control_id)
                else:
                    rig.consumer.replay(entry.control_id)
            rig.consumer.poll()
        assert not rig.dlq.pending()

        truth = BedService()
        expected_ids = []
        for record in rig.log.feed_order():
            if record.control_id in self.malformed or record.control_id in self.skipped:
                continue
            truth.apply(parse_adt(record.value), record.timestamp)
            expected_ids.append(record.control_id)
        assert rig.service.snapshot() == truth.snapshot()
        applied_ids = [e.control_id for e in rig.service.ledger]
        assert sorted(applied_ids) == sorted(expected_ids)  # each exactly once
        assert rig.log.committed == [rig.log.end_offset(p) for p in range(rig.log.partitions)]


FeedMachine.TestCase.settings = settings(
    max_examples=100, stateful_step_count=30, deadline=None, database=None
)
TestFeedInvariants = FeedMachine.TestCase
