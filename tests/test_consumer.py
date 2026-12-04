import pytest

from keypark.beds import FailureSchedule
from keypark.policy import RetryPolicy

from .conftest import Rig

ICU_DOWN = FailureSchedule(unmapped_until={"ICU-B": 5000.0})
POLICY = RetryPolicy(base=1.0, cap=60.0, dependency_cap=600.0, max_attempts=6)


def applied_for(rig: Rig, patient: str) -> list[str]:
    return [e.control_id for e in rig.service.ledger if e.patient_id == patient]


def test_failing_message_parks_its_patient_not_the_feed():
    rig = Rig(ICU_DOWN, POLICY)
    a1 = rig.send("PA", "A01", "ICU-B")  # fails: ward not mapped
    a2 = rig.send("PA", "A08")
    b1 = rig.send("PB", "A01")
    b2 = rig.send("PB", "A03")
    rig.at(0.0)
    assert applied_for(rig, "PB") == [b1, b2]  # the other patient is not delayed at all
    assert applied_for(rig, "PA") == []
    snap = rig.consumer.snapshot()
    assert snap["retrying"] == {a1}
    assert snap["parked"] == {a2}


def test_parked_messages_wait_for_the_head_and_apply_in_feed_order():
    rig = Rig(FailureSchedule(unmapped_until={"ICU-B": 20.0}), RetryPolicy(max_attempts=None))
    ids = [rig.send("PA", t, "ICU-B" if t == "A01" else "MED-1") for t in ("A01", "A08", "A03")]
    rig.at(0.0)
    assert applied_for(rig, "PA") == []
    rig.settle()
    assert applied_for(rig, "PA") == ids
    assert rig.service.snapshot()["PA"][0] == "discharged"


def test_dead_letter_after_max_attempts_keeps_the_key_parked_until_replay():
    rig = Rig(ICU_DOWN, POLICY)
    head = rig.send("PA", "A01", "ICU-B")
    follower = rig.send("PA", "A03")
    rig.at(0.0)
    rig.settle(limit=4000.0)
    entry = rig.dlq.get(head)
    assert entry.status == "open" and entry.attempts == 6 and entry.error_class == "dependency"
    assert rig.consumer.next_wakeup() is None
    assert rig.consumer.snapshot() == {
        "applied": set(),
        "retrying": set(),
        "parked": {follower},
        "dead": {head},
    }
    assert applied_for(rig, "PA") == []
    rig.at(6000.0)  # the ward is mapped now
    rig.consumer.replay(head)
    rig.at(6000.0)
    assert applied_for(rig, "PA") == [head, follower]
    assert rig.dlq.status(head) == "resolved"
    assert rig.consumer.snapshot()["parked"] == set()


def test_poison_is_dead_lettered_on_the_first_attempt_and_parks_until_skip():
    rig = Rig()
    ok = rig.send("PA", "A01")
    poison = rig.send(
        "PA", "A08", raw="MSH|^~\\&|EHR|X|B|X|20261105080000||ADT^A08|Z|P|2.5\rEVN|A08|1"
    )
    after = rig.send("PA", "A03")
    other = rig.send("PB", "A01")
    rig.at(0.0)
    entry = rig.dlq.get(poison)
    assert entry.attempts == 1 and entry.error_class == "poison"
    assert applied_for(rig, "PA") == [ok]  # the discharge waits behind the poison message
    assert applied_for(rig, "PB") == [other]
    rig.at(1e6)
    assert applied_for(rig, "PA") == [ok]
    rig.consumer.skip(poison)
    assert applied_for(rig, "PA") == [ok, after]
    assert rig.dlq.status(poison) == "skipped"


def test_replay_of_something_not_dead_lettered_is_refused():
    rig = Rig()
    cid = rig.send("PA", "A01")
    rig.at(0.0)
    for action in (rig.consumer.replay, rig.consumer.skip):
        with pytest.raises(KeyError):
            action(cid)


def test_committed_offset_is_the_low_water_mark():
    rig = Rig(ICU_DOWN, POLICY)
    stuck = rig.send("PA", "A01", "ICU-B")
    others = [rig.send(f"P{i}", "A01") for i in range(6)]
    rig.at(0.0)
    record = rig.log.get(stuck)
    partition = record.partition
    assert rig.log.committed[partition] == record.offset  # cannot pass the retrying message
    for cid in others:
        other = rig.log.get(cid)
        if other.partition != partition:
            assert rig.log.committed[other.partition] == rig.log.end_offset(other.partition)
    rig.settle(limit=4000.0)  # dead-lettered: durable in the queue, the commit moves on
    assert rig.log.committed[partition] == rig.log.end_offset(partition)


def test_commit_stays_below_parked_followers_of_a_dead_letter():
    rig = Rig(ICU_DOWN, POLICY)
    head = rig.send("PA", "A01", "ICU-B")
    follower = rig.send("PA", "A08")
    rig.at(0.0)
    rig.settle(limit=4000.0)
    p = rig.log.get(head).partition
    assert rig.log.committed[p] == rig.log.get(follower).offset


def test_restart_resumes_from_committed_offset_and_applies_nothing_twice():
    rig = Rig()
    first = [rig.send("PA", "A01"), rig.send("PA", "A08")]
    rig.at(0.0)
    committed = list(rig.log.committed)
    assert committed == [rig.log.end_offset(p) for p in range(2)]
    more = rig.send("PA", "A03")
    rig.at(1.0)
    rig.consumer = rig.new_consumer()
    rig.at(2.0)
    assert applied_for(rig, "PA") == [*first, more]
    assert rig.service.redeliveries == 0


def test_restart_rebuilds_parked_lanes_from_the_dead_letter_queue():
    rig = Rig(ICU_DOWN, POLICY)
    head = rig.send("PA", "A01", "ICU-B")
    follower = rig.send("PA", "A03")
    rig.at(0.0)
    rig.settle(limit=4000.0)
    rig.consumer = rig.new_consumer()  # crash: lanes and retry state are gone
    rig.at(4001.0)
    assert applied_for(rig, "PA") == []  # the redelivered follower did not jump the queue
    assert rig.consumer.snapshot()["parked"] == {follower}
    rig.at(6000.0)
    rig.consumer.replay(head)
    rig.at(6000.0)
    assert applied_for(rig, "PA") == [head, follower]


def test_a_replay_in_flight_at_a_crash_goes_back_to_the_operator():
    rig = Rig(ICU_DOWN, POLICY)
    head = rig.send("PA", "A01", "ICU-B")
    rig.at(0.0)
    rig.settle(limit=4000.0)
    rig.consumer.replay(head)
    assert rig.dlq.status(head) == "replaying"
    rig.consumer = rig.new_consumer()
    assert rig.dlq.status(head) == "open"


def test_timeout_after_apply_is_retried_without_a_second_application():
    rig = Rig(FailureSchedule(seed=2, transient_rate=1.0, timeout_share=1.0), POLICY)
    cids = [rig.send("PA", "A01"), rig.send("PA", "A03")]
    rig.at(0.0)
    rig.settle()
    assert applied_for(rig, "PA") == cids
    assert rig.service.redeliveries >= 1  # the retry found the change already there
    assert rig.service.snapshot()["PA"][0] == "discharged"


def test_conservation_every_consumed_message_is_in_exactly_one_state():
    rig = Rig(ICU_DOWN, POLICY)
    for i in range(10):
        rig.send(
            f"P{i % 3}", "A01" if i < 3 else "A08", "ICU-B" if i % 3 == 0 and i < 3 else "MED-1"
        )
    rig.at(0.0)
    for t in (10.0, 100.0, 3000.0, 6000.0):
        rig.at(t)
        snap = rig.consumer.snapshot()
        groups = list(snap.values())
        union = set().union(*groups)
        assert union == rig.consumer.consumed
        assert sum(len(g) for g in groups) == len(union)
