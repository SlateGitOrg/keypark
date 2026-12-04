from keypark.beds import FailureSchedule
from keypark.naive import BlockingConsumer, SkipToDlqConsumer
from keypark.policy import RetryPolicy

from .conftest import Rig

ICU_DOWN = FailureSchedule(unmapped_until={"ICU-B": 5000.0})
POLICY = RetryPolicy(base=1.0, cap=60.0, dependency_cap=600.0, max_attempts=5)


def make(kind, rig: Rig):
    args = (rig.log, rig.service.apply, rig.clock, rig.dlq, POLICY, rig.rng)
    rig.consumer = BlockingConsumer(*args) if kind == "blocking" else SkipToDlqConsumer(*args, 3)
    return rig.consumer


def feed(rig: Rig):
    """P1's admit is stuck on ICU-B; P2 shares its partition if the keys collide."""
    stuck = rig.send("P1", "A01", "ICU-B")
    others = [rig.send(f"Q{i}", "A01") for i in range(8)]
    return stuck, others


def test_blocking_consumer_holds_up_other_patients_on_the_same_partition():
    rig = Rig(ICU_DOWN, POLICY)
    stuck, others = feed(rig)
    make("blocking", rig)
    rig.at(0.0)
    p = rig.log.get(stuck).partition
    same = [c for c in others if rig.log.get(c).partition == p]
    assert same, "the fixture needs a patient on the blocked partition"
    assert not any(rig.service.has_applied(c) for c in same)
    assert all(rig.service.has_applied(c) for c in others if c not in same)
    rig.settle(limit=1e6)  # the ward comes back and the partition drains
    assert all(rig.service.has_applied(c) for c in others)
    assert rig.service.has_applied(stuck)
    assert len(rig.dlq) == 0  # it never gives up on a dependency error


def test_skip_consumer_dead_letters_after_n_attempts_and_moves_on():
    rig = Rig(ICU_DOWN, POLICY)
    stuck, others = feed(rig)
    make("skip", rig)
    rig.at(0.0)
    rig.settle(limit=4000.0)
    assert rig.dlq.get(stuck).attempts == 3
    assert all(rig.service.has_applied(c) for c in others)
    assert rig.log.committed == [rig.log.end_offset(p) for p in range(2)]


def test_skip_consumer_applies_a_discharge_before_the_admit_it_dead_lettered():
    rig = Rig(ICU_DOWN, POLICY)
    admit = rig.send("P1", "A01", "ICU-B")
    discharge = rig.send("P1", "A03")
    make("skip", rig)
    rig.at(0.0)
    rig.settle(limit=4000.0)
    assert [e.control_id for e in rig.service.ledger] == [discharge]  # a no-op, out of order
    rig.at(6000.0)
    rig.consumer.replay(admit)
    rig.at(6000.0)
    # The replayed admit lands after the discharge: the patient is in a bed they left.
    assert rig.service.snapshot()["P1"][0] == "admitted"
    assert [e.control_id for e in rig.service.ledger] == [discharge, admit]


def test_naive_consumers_dead_letter_poison_at_once_and_continue():
    for kind in ("blocking", "skip"):
        rig = Rig()
        bad = rig.send("P1", "A01", raw="not hl7")
        good = rig.send("P1", "A01")
        make(kind, rig)
        rig.at(0.0)
        assert rig.dlq.get(bad).attempts == 1
        assert rig.service.has_applied(good)
        rig.consumer.skip(bad)
        assert rig.dlq.status(bad) == "skipped"


def test_naive_consumer_does_not_redeliver_dead_lettered_records_after_restart():
    rig = Rig(ICU_DOWN, POLICY)
    admit = rig.send("P1", "A01", "ICU-B")
    make("skip", rig)
    rig.at(0.0)
    rig.settle(limit=4000.0)
    rig.log.committed[:] = [0, 0]  # as if the commit had not been written yet
    make("skip", rig)
    rig.at(4001.0)
    assert rig.dlq.get(admit).attempts == 3
    assert not rig.service.has_applied(admit)
