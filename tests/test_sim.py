"""Whole-feed runs on the seeded three-day scenario (seed 9)."""

from dataclasses import replace

import pytest

from keypark.scenario import load_scenario
from keypark.sim import run

SEED = 9
SCENARIO = load_scenario()
FAULT_FREE = replace(SCENARIO, transient_rate=0.0, unmapped_until={}, crash=None)
CRASH_ONLY = replace(SCENARIO, transient_rate=0.0, unmapped_until={})


@pytest.fixture(scope="module")
def parked():
    return run(SCENARIO, "parked", SEED)


@pytest.fixture(scope="module")
def skip():
    return run(SCENARIO, "skip", SEED)


@pytest.fixture(scope="module")
def blocking():
    return run(SCENARIO, "blocking", SEED)


@pytest.fixture(scope="module")
def fault_free():
    return run(FAULT_FREE, "parked", SEED)


def test_skip_to_dlq_leaves_ghost_beds_and_out_of_order_applications(skip):
    assert skip.metrics.ghost_beds >= 5
    assert skip.metrics.out_of_order >= 20
    assert skip.metrics.patients_differing_from_truth >= skip.metrics.ghost_beds


def test_parked_consumer_has_no_ghost_beds_no_reordering_and_the_true_final_state(parked):
    assert parked.metrics.ghost_beds == 0
    assert parked.metrics.out_of_order == 0
    assert parked.service.snapshot() == parked.truth
    assert parked.metrics.patients_differing_from_truth == 0
    assert parked.metrics.dlq_open == 0


def test_every_message_is_applied_once_by_every_consumer(parked, skip, blocking):
    for result in (parked, skip, blocking):
        malformed = len(result.info.malformed_ids)
        assert result.metrics.applied == result.metrics.messages - malformed
        ids = [e.control_id for e in result.service.ledger]
        assert len(ids) == len(set(ids))


def test_blocking_consumer_delays_unaffected_patients_by_more_than_an_hour(blocking):
    assert blocking.metrics.unaffected_p95 > 3600.0
    assert blocking.metrics.ghost_beds == 0  # blocking keeps order; it pays in latency


def test_parked_p95_latency_for_unaffected_patients_is_within_ten_percent_of_fault_free(
    parked, fault_free
):
    # p95 is quantised by the one-second poll interval, so this alone says little; the tail
    # test below is the stricter check.
    base = fault_free.metrics.unaffected_p95
    assert base > 0
    assert abs(parked.metrics.unaffected_p95 - base) <= 0.10 * base


def _unaffected_latencies(result):
    """Latencies of messages for patients who never touched ICU-B and had no malformed message
    (a malformed message parks its patient until the operator skips it, by design)."""
    parked_by_poison = {result.log.get(c).key for c in result.info.malformed_ids}
    out = []
    for event in result.service.ledger:
        record = result.log.get(event.control_id)
        if record.key not in result.info.icu_b_patients and record.key not in parked_by_poison:
            out.append(event.time - record.timestamp)
    return out


def test_parked_tail_latency_for_unaffected_patients_stays_close_to_fault_free(parked, fault_free):
    base = _unaffected_latencies(fault_free)
    got = _unaffected_latencies(parked)
    assert len(got) == len(base) > 20_000
    assert max(base) <= SCENARIO.poll_interval
    assert sum(1 for x in got if x > 5.0) <= 5  # a handful of retried messages
    assert max(got) <= 60.0  # the worst is a retry or the 30 s consumer restart, not hours


def test_crash_after_offset_9000_ends_in_the_fault_free_state(parked, fault_free):
    assert parked.crashed
    assert parked.service.snapshot() == fault_free.service.snapshot()
    assert parked.service.redeliveries > 0  # messages really were delivered a second time
    ids = [e.control_id for e in parked.service.ledger]
    assert len(ids) == len(set(ids)) == len(fault_free.service.ledger)  # none applied twice
    assert parked.log.committed == [parked.log.end_offset(p) for p in range(4)]


def test_crash_during_the_icu_b_outage_rebuilds_the_dead_letter_lanes(fault_free):
    assert SCENARIO.crash is not None
    early = replace(SCENARIO, crash=replace(SCENARIO.crash, after_seq=1_500))
    result = run(early, "parked", SEED)
    assert result.crashed
    # position 1,500 is about hour 6.6, while ICU-B is still unmapped (until hour 12)
    first = result.log.fetch(early.crash.partition, 0, until=float("inf"), limit=1)[0]
    assert first.timestamp < 12 * 3600.0
    assert result.service.snapshot() == result.truth == fault_free.service.snapshot()
    assert result.service.redeliveries > 0
    ids = [e.control_id for e in result.service.ledger]
    assert len(ids) == len(set(ids)) == len(fault_free.service.ledger)
    assert result.metrics.dlq_open == 0
    assert result.log.committed == [result.log.end_offset(p) for p in range(4)]


def test_crash_alone_is_invisible_in_the_final_state(fault_free):
    crashed = run(CRASH_ONLY, "parked", SEED)
    assert crashed.crashed and not fault_free.crashed
    assert crashed.service.snapshot() == fault_free.service.snapshot()
    assert crashed.service.redeliveries > 0


def test_every_malformed_message_is_dead_lettered_once_and_its_patient_stays_parked():
    result = run(SCENARIO, "parked", SEED, operator=())
    malformed = result.info.malformed_ids
    assert len(malformed) == 12
    poison = {e.control_id: e for e in result.dlq.pending() if e.error_class == "poison"}
    assert set(poison) == malformed
    assert all(e.attempts == 1 for e in poison.values())
    applied = {e.control_id for e in result.service.ledger}
    for cid in malformed:
        record = result.log.get(cid)
        later = [
            r
            for r in result.log.feed_order()
            if r.key == record.key and r.seq > record.seq and r.control_id not in malformed
        ]
        assert later, "the fixture should have messages after the malformed one"
        assert not any(r.control_id in applied for r in later)


def test_skipping_the_poison_messages_releases_the_patients(parked):
    skipped = [e for e in parked.dlq.entries() if e.status == "skipped"]
    assert {e.control_id for e in skipped} == parked.info.malformed_ids
    for entry in skipped:
        later = [
            r
            for r in parked.log.feed_order()
            if r.key == entry.record.key
            and r.seq > entry.record.seq
            and r.control_id not in parked.info.malformed_ids
        ]
        assert all(parked.service.has_applied(r.control_id) for r in later)


def test_icu_b_dead_letters_are_replayed_at_hour_13(parked):
    resolved = [e for e in parked.dlq.entries() if e.status == "resolved"]
    assert resolved and all(e.error_class == "dependency" for e in resolved)
    for entry in resolved:
        event = next(e for e in parked.service.ledger if e.control_id == entry.control_id)
        assert event.time >= 13 * 3600.0


def test_runs_are_deterministic():
    small = replace(SCENARIO, feed=replace(SCENARIO.feed, encounters=300, malformed=3))
    a = run(small, "parked", 3)
    b = run(small, "parked", 3)
    assert a.service.ledger == b.service.ledger
    assert a.metrics == b.metrics
    assert [e.control_id for e in a.dlq.entries()] == [e.control_id for e in b.dlq.entries()]
