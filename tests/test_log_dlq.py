import pytest

from keypark.dlq import DeadLetterQueue
from keypark.log import PartitionedLog


def make_log() -> PartitionedLog:
    log = PartitionedLog(3)
    for i in range(9):
        log.append(f"K{i % 4}", f"C{i}", "x", float(i))
    return log


def test_partition_for_is_stable_and_keeps_a_key_together():
    log = make_log()
    assert log.partition_for("K1") == PartitionedLog(3).partition_for("K1")
    partitions = {log.get(f"C{i}").partition for i in range(9) if i % 4 == 1}
    assert len(partitions) == 1


def test_offsets_are_dense_per_partition_and_seq_is_global():
    log = make_log()
    for p in range(3):
        offsets = [r.offset for r in log.fetch(p, 0, until=100.0)]
        assert offsets == list(range(len(offsets)))
    assert [r.seq for r in log.feed_order()] == list(range(9))


def test_fetch_returns_only_arrived_records_and_honours_limit():
    log = PartitionedLog(1)
    for i in range(5):
        log.append("K", f"C{i}", "x", float(i * 10))
    assert [r.control_id for r in log.fetch(0, 0, until=20.0)] == ["C0", "C1", "C2"]
    assert [r.control_id for r in log.fetch(0, 2, until=100.0, limit=2)] == ["C2", "C3"]
    assert log.arrival_at(0, 3) == 30.0
    assert log.arrival_at(0, 5) is None


def test_commit_only_moves_forward_and_not_past_the_end():
    log = PartitionedLog(1)
    log.append("K", "C0", "x", 0.0)
    log.commit(0, 1)
    with pytest.raises(ValueError, match="move back"):
        log.commit(0, 0)
    with pytest.raises(ValueError, match="past the end"):
        log.commit(0, 2)


def test_append_rejects_duplicates_and_time_going_back():
    log = PartitionedLog(1)
    log.append("K", "C0", "x", 5.0)
    with pytest.raises(ValueError, match="duplicate"):
        log.append("K", "C0", "x", 6.0)
    with pytest.raises(ValueError, match="time order"):
        log.append("K", "C1", "x", 4.0)


def test_dlq_status_transitions():
    log = make_log()
    dlq = DeadLetterQueue()
    rec = log.get("C3")
    dlq.add(rec, error_class="dependency", reason="r", attempts=12, now=100.0)
    assert dlq.status("C3") == "open"
    dlq.mark_replaying("C3")
    with pytest.raises(ValueError, match="expected open"):
        dlq.mark_skipped("C3")
    dlq.reopen_replaying()
    assert dlq.status("C3") == "open"
    dlq.mark_replaying("C3")
    dlq.mark_resolved("C3")
    assert dlq.status("C3") == "resolved"
    assert dlq.pending() == []
    assert dlq.status("nope") is None


def test_dlq_pending_is_in_feed_order():
    log = make_log()
    dlq = DeadLetterQueue()
    for cid in ("C7", "C2", "C5"):
        dlq.add(log.get(cid), error_class="poison", reason="r", attempts=1, now=0.0)
    assert [e.control_id for e in dlq.pending()] == ["C2", "C5", "C7"]
