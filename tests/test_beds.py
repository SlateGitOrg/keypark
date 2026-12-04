import pytest

from keypark.beds import BedService, FailureSchedule
from keypark.errors import RequestTimeout, ServiceUnavailable, WardNotMapped
from keypark.hl7 import parse_adt

from .conftest import make_message


def msg(cid, patient, trigger, unit="MED-1"):
    return parse_adt(make_message(cid, patient, trigger, unit))


def test_admit_transfer_discharge_lifecycle():
    svc = BedService()
    svc.apply(msg("1", "P1", "A01", "MED-1"), 0)
    assert svc.snapshot()["P1"][:2] == ("admitted", ("MED-1", "1", "1"))
    svc.apply(msg("2", "P1", "A02", "ICU-A"), 1)
    assert svc.snapshot()["P1"][:2] == ("admitted", ("ICU-A", "1", "1"))
    assert svc.occupied_beds() == {("ICU-A", "1", "1"): ["P1"]}
    svc.apply(msg("3", "P1", "A03", "ICU-A"), 2)
    assert svc.snapshot()["P1"][:2] == ("discharged", None)
    assert svc.occupied_beds() == {}


def test_transfer_for_unknown_patient_places_them_at_the_new_location():
    svc = BedService()
    svc.apply(msg("1", "P9", "A02", "CARD"), 0)
    assert svc.snapshot()["P9"][:2] == ("admitted", ("CARD", "1", "1"))


def test_discharge_for_unknown_patient_is_a_no_op():
    svc = BedService()
    assert svc.apply(msg("1", "P9", "A03"), 0) is True
    assert svc.snapshot() == {}
    assert len(svc.ledger) == 1  # applied, with no effect


def test_update_and_cancel_for_unknown_patient_are_no_ops_and_known_patients_change():
    svc = BedService()
    svc.apply(msg("1", "P9", "A08"), 0)
    svc.apply(msg("2", "P9", "A11"), 0)
    assert svc.snapshot() == {}
    svc.apply(msg("3", "P1", "A01"), 0)
    svc.apply(msg("4", "P1", "A11"), 0)
    assert svc.snapshot()["P1"][:2] == ("cancelled", None)


def test_apply_is_idempotent_by_control_id():
    svc = BedService()
    m = msg("1", "P1", "A01")
    assert svc.apply(m, 0) is True
    svc.apply(msg("2", "P1", "A03"), 1)
    assert svc.apply(m, 2) is False  # a redelivered admit must not re-admit
    assert svc.snapshot()["P1"][0] == "discharged"
    assert svc.redeliveries == 1
    assert len(svc.ledger) == 2


def test_ward_unmapped_until_a_given_time_for_admits_and_transfers_only():
    svc = BedService(FailureSchedule(unmapped_until={"ICU-B": 100.0}))
    with pytest.raises(WardNotMapped):
        svc.apply(msg("1", "P1", "A01", "ICU-B"), 99.9)
    svc.apply(msg("2", "P2", "A08", "ICU-B"), 50.0)  # updates are not blocked
    svc.apply(msg("3", "P1", "A01", "ICU-B"), 100.0)
    assert "P1" in svc.snapshot()


def test_transient_faults_depend_on_seed_and_message_not_call_order():
    schedule = FailureSchedule(seed=9, transient_rate=0.3)
    first = [schedule.transient_fault(f"M{i}", 1) for i in range(200)]
    again = [schedule.transient_fault(f"M{i}", 1) for i in reversed(range(200))][::-1]
    assert first == again
    hit = sum(1 for f in first if f)
    assert 40 < hit < 80
    assert {f for f in first if f} == {"timeout", "unavailable"}
    assert all(schedule.transient_fault(f"M{i}", 2) is None for i in range(200))


def test_unavailable_changes_nothing_and_timeout_applies_then_raises():
    cid_unavailable = cid_timeout = None
    schedule = FailureSchedule(seed=1, transient_rate=1.0, timeout_share=0.5)
    for i in range(50):
        kind = schedule.transient_fault(f"M{i}", 1)
        cid_unavailable = (
            f"M{i}" if kind == "unavailable" and not cid_unavailable else cid_unavailable
        )
        cid_timeout = f"M{i}" if kind == "timeout" and not cid_timeout else cid_timeout
    svc = BedService(schedule)
    with pytest.raises(ServiceUnavailable):
        svc.apply(msg(cid_unavailable, "P1", "A01"), 0)
    assert svc.snapshot() == {}
    with pytest.raises(RequestTimeout):
        svc.apply(msg(cid_timeout, "P2", "A01"), 0)
    assert "P2" in svc.snapshot()  # the response was lost, the change was not
    assert svc.apply(msg(cid_timeout, "P2", "A01"), 1) is False  # the retry is a no-op
