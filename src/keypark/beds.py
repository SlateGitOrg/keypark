"""A fake bed-management service.

Semantics, per trigger event (the service applies what it is told, in the order it is told):

* A01 admit: the patient is admitted at the location, replacing any earlier record.
* A02 transfer: the patient moves to the new location and is admitted there. For an unknown
  patient the service places them at the new location. For a discharged patient it re-occupies
  a bed, because a transfer is a statement that the patient is in a bed.
* A03 discharge: the patient is discharged and the bed is freed. For an unknown patient this is
  a no-op (there is nothing to discharge).
* A08 update: the patient's name is updated. Unknown patient: no-op.
* A11 cancel admit: the admission is cancelled and the bed is freed. Unknown patient: no-op.

Applying is idempotent by message control id.
"""

import random
from collections.abc import Mapping
from dataclasses import dataclass, field

from keypark.errors import RequestTimeout, ServiceUnavailable, WardNotMapped
from keypark.hl7 import AdtMessage, Location

ADMITTED = "admitted"
DISCHARGED = "discharged"
CANCELLED = "cancelled"

PatientView = tuple[str, tuple[str, str, str] | None, str, str]


@dataclass(frozen=True)
class FailureSchedule:
    """Seeded faults. Every decision depends only on the seed and the message, never on the
    order of calls, so different consumers face exactly the same faults."""

    seed: int = 0
    transient_rate: float = 0.0
    timeout_share: float = 1 / 3
    max_failures: int = 1
    unmapped_until: Mapping[str, float] = field(default_factory=dict)

    def ward_unmapped(self, msg: AdtMessage, now: float) -> bool:
        if msg.trigger not in ("A01", "A02"):
            return False
        until = self.unmapped_until.get(msg.location.unit)
        return until is not None and now < until

    def transient_fault(self, control_id: str, call_number: int) -> str | None:
        if self.transient_rate <= 0:
            return None
        rng = random.Random(f"{self.seed}:{control_id}")
        if rng.random() >= self.transient_rate:
            return None
        failures = rng.randint(1, self.max_failures)
        kind = "timeout" if rng.random() < self.timeout_share else "unavailable"
        return kind if call_number <= failures else None


@dataclass
class PatientBed:
    patient_id: str
    status: str
    location: Location | None
    family_name: str
    given_name: str

    def view(self) -> PatientView:
        loc = (self.location.unit, self.location.room, self.location.bed) if self.location else None
        return (self.status, loc, self.family_name, self.given_name)

    @property
    def occupying(self) -> bool:
        return self.status == ADMITTED


@dataclass(frozen=True)
class AppliedEvent:
    control_id: str
    patient_id: str
    trigger: str
    time: float


class BedService:
    def __init__(self, schedule: FailureSchedule | None = None) -> None:
        self.schedule = schedule or FailureSchedule()
        self.patients: dict[str, PatientBed] = {}
        self.ledger: list[AppliedEvent] = []
        self.redeliveries = 0
        self._applied: set[str] = set()
        self._calls: dict[str, int] = {}

    def has_applied(self, control_id: str) -> bool:
        return control_id in self._applied

    def apply(self, msg: AdtMessage, now: float) -> bool:
        """Apply ``msg``. Returns False when it was already applied (a redelivery)."""
        cid = msg.control_id
        if cid in self._applied:
            self.redeliveries += 1
            return False
        if self.schedule.ward_unmapped(msg, now):
            raise WardNotMapped(f"ward {msg.location.unit} is not mapped yet")
        self._calls[cid] = call_number = self._calls.get(cid, 0) + 1
        fault = self.schedule.transient_fault(cid, call_number)
        if fault == "unavailable":
            raise ServiceUnavailable("503 from the bed service")
        self._apply(msg)
        self._applied.add(cid)
        self.ledger.append(AppliedEvent(cid, msg.patient_id, msg.trigger, now))
        if fault == "timeout":
            raise RequestTimeout("timed out after the change was applied")
        return True

    def _apply(self, msg: AdtMessage) -> None:
        patient = self.patients.get(msg.patient_id)
        trigger = msg.trigger
        if trigger in ("A01", "A02") and (patient is None or trigger == "A01"):
            self.patients[msg.patient_id] = PatientBed(
                msg.patient_id, ADMITTED, msg.location, msg.family_name, msg.given_name
            )
        elif patient is None:
            return
        elif trigger == "A02":
            patient.status, patient.location = ADMITTED, msg.location
        elif trigger == "A03":
            patient.status, patient.location = DISCHARGED, None
        elif trigger == "A08":
            patient.family_name, patient.given_name = msg.family_name, msg.given_name
        elif trigger == "A11":
            patient.status, patient.location = CANCELLED, None

    def snapshot(self) -> dict[str, PatientView]:
        return {pid: p.view() for pid, p in sorted(self.patients.items())}

    def occupied_beds(self) -> dict[tuple[str, str, str], list[str]]:
        beds: dict[tuple[str, str, str], list[str]] = {}
        for pid, patient in sorted(self.patients.items()):
            if patient.occupying and patient.location:
                loc = patient.location
                beds.setdefault((loc.unit, loc.room, loc.bed), []).append(pid)
        return beds
