from dataclasses import replace

import pytest

from keypark.feed import FeedConfig, build_feed
from keypark.hl7 import ParseError, parse_adt


@pytest.fixture(scope="module")
def feed():
    return build_feed(FeedConfig(), 9)


def test_same_seed_same_feed_and_different_seed_differs():
    small = FeedConfig(encounters=200, malformed=3)
    a, _ = build_feed(small, 4)
    b, _ = build_feed(small, 4)
    c, _ = build_feed(small, 5)
    assert [(r.control_id, r.value, r.timestamp) for r in a.feed_order()] == [
        (r.control_id, r.value, r.timestamp) for r in b.feed_order()
    ]
    assert [r.value for r in a.feed_order()] != [r.value for r in c.feed_order()]


def test_size_and_message_mix_match_the_documented_shape(feed):
    log, info = feed
    total = len(log)
    assert 22_000 <= total <= 26_000
    share = {t: n / total for t, n in info.trigger_counts.items()}
    assert info.trigger_counts["A01"] == 4000
    assert 0.15 <= share["A01"] <= 0.19
    assert 0.18 <= share["A02"] <= 0.22
    assert 0.12 <= share["A03"] <= 0.16
    assert 0.43 <= share["A08"] <= 0.47
    assert 0.02 <= share["A11"] <= 0.04


def test_spans_three_days_over_four_partitions_keyed_by_patient(feed):
    log, _ = feed
    records = log.feed_order()
    assert records[0].timestamp >= 0 and records[-1].timestamp < 3 * 86400
    assert [log.end_offset(p) > 4000 for p in range(4)] == [True] * 4
    by_patient: dict[str, set[int]] = {}
    for r in records:
        by_patient.setdefault(r.key, set()).add(r.partition)
    assert len(by_patient) == 4000
    assert all(len(parts) == 1 for parts in by_patient.values())


def test_about_five_percent_of_admits_and_transfers_involve_icu_b(feed):
    log, info = feed
    moves = [
        parse_adt(r.value)
        for r in log.feed_order()
        if r.control_id not in info.malformed_ids and ("ADT^A01" in r.value or "ADT^A02" in r.value)
    ]
    icu_b = sum(1 for m in moves if m.location.unit == "ICU-B")
    assert 0.04 <= icu_b / len(moves) <= 0.06


def test_exactly_twelve_malformed_messages_on_twelve_patients_and_they_fail_to_parse(feed):
    log, info = feed
    assert len(info.malformed_ids) == 12 and len(info.malformed_patients) == 12
    for record in log.feed_order():
        if record.control_id in info.malformed_ids:
            with pytest.raises(ParseError):
                parse_adt(record.value)
        else:
            parse_adt(record.value)


def test_malformed_messages_cover_four_failure_kinds(feed):
    log, info = feed
    seen = set()
    for cid in info.malformed_ids:
        with pytest.raises(ParseError) as caught:
            parse_adt(log.get(cid).value)
        seen.add((caught.value.segment, caught.value.field))
    assert seen == {("PV1", 3), ("PID", 3), ("EVN", 2), ("MSH", 9)}


def test_every_patient_starts_with_an_admit(feed):
    log, info = feed
    first: dict[str, str] = {}
    for record in log.feed_order():
        if record.control_id not in info.malformed_ids:
            first.setdefault(record.key, parse_adt(record.value).trigger)
    assert set(first.values()) == {"A01"}


def test_config_changes_take_effect():
    log, info = build_feed(replace(FeedConfig(), encounters=50, malformed=0), 1)
    assert info.malformed_ids == set()
    assert info.trigger_counts["A01"] == 50
