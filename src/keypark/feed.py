"""A seeded generator for the ADT feed: encounters, messages, malformed messages.

Every encounter is one patient: an admit (A01), some transfers (A02) and updates (A08), then a
discharge (A03) or, for cancelled admissions, a cancel (A11). Encounters that run past the end
of the feed simply have no discharge. Messages are keyed by patient id, so all of a patient's
messages share a partition.
"""

import random
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from keypark.hl7 import Location, render_adt
from keypark.log import PartitionedLog

ICU_B = "ICU-B"
WARDS = {
    "ICU-A": 12,
    "MED-1": 30,
    "MED-2": 30,
    "SURG-1": 24,
    "SURG-2": 24,
    "ORTH": 20,
    "PEDS": 16,
    "MAT": 14,
    "CARD": 18,
}
FAMILY_NAMES = (
    "Abara", "Brandt", "Castillo", "Dunmore", "Eriksen", "Fofana", "Gallo", "Haddad", "Ivanova",
    "Jansen", "Kowalski", "Lindqvist", "Moreau", "Nakamura", "O'Brien", "Petrov", "Quigley",
    "Rossi", "Smith&Jones", "Tanaka", "Ueda", "Vargas", "Walker", "Yilmaz", "Zielinski",
)  # fmt: skip
GIVEN_NAMES = (
    "Ada", "Ben", "Chloe", "Dev", "Elena", "Femi", "Grace", "Hugo", "Iris", "Jon", "Kira", "Leo",
    "Mia", "Noor", "Omar", "Priya", "Quinn", "Ravi", "Sofia", "Tomas", "Uma", "Vera", "Will",
)  # fmt: skip
_MALFORMED_KINDS = ("pv1-truncated", "pid-empty-id", "evn-bad-time", "msh-bad-trigger")


@dataclass(frozen=True)
class FeedConfig:
    encounters: int = 4000
    days: int = 3
    partitions: int = 4
    malformed: int = 12
    icu_b_share: float = 0.05
    cancel_share: float = 0.18
    start: datetime = datetime(2026, 11, 5)


@dataclass
class FeedInfo:
    """What the generator knows about the feed it built."""

    icu_b_patients: set[str] = field(default_factory=set)
    malformed_ids: set[str] = field(default_factory=set)
    malformed_patients: set[str] = field(default_factory=set)
    trigger_counts: Counter = field(default_factory=Counter)


@dataclass
class _Event:
    ts: int
    patient: int
    step: int
    trigger: str
    location: Location
    family: str
    given: str


def _location(rng: random.Random, share: float, avoid: Location | None = None) -> Location:
    while True:
        ward = ICU_B if rng.random() < share else rng.choice(list(WARDS))
        beds = 12 if ward == ICU_B else WARDS[ward]
        loc = Location(ward, str(100 + rng.randint(1, beds) // 2), str(rng.randint(1, 2)))
        if loc != avoid:
            return loc


def _encounter_events(
    rng: random.Random, cfg: FeedConfig, index: int, horizon: int
) -> list[_Event]:
    family, given = rng.choice(FAMILY_NAMES), rng.choice(GIVEN_NAMES)
    start = int(rng.uniform(0, horizon * 0.6))
    location = _location(rng, cfg.icu_b_share)
    events = [_Event(start, index, 0, "A01", location, family, given)]
    if rng.random() < cfg.cancel_share:
        end = start + int(rng.uniform(600, 5400))
        middle = ["A08"] * rng.choice([0, 0, 1])
        terminal = "A11"
    else:
        if rng.random() < 0.35:
            length = 3600 + rng.expovariate(1 / (5 * 3600))
        else:
            length = rng.uniform(12 * 3600, 36 * 3600)
        end = start + int(length)
        transfers = rng.choices([0, 1, 2, 3], weights=[12, 43, 33, 12])[0]
        updates = rng.choices([1, 2, 3, 4, 5], weights=[10, 20, 30, 25, 15])[0]
        middle = ["A02"] * transfers + ["A08"] * updates
        terminal = "A03"
    rng.shuffle(middle)
    times = sorted(int(rng.uniform(start + 30, max(start + 31, end - 30))) for _ in middle)
    for trigger, ts in zip(middle, times, strict=True):
        if ts >= horizon:
            continue
        if trigger == "A02":
            location = _location(rng, cfg.icu_b_share, avoid=location)
        events.append(_Event(ts, index, len(events), trigger, location, family, given))
    if end < horizon:
        events.append(_Event(end, index, len(events), terminal, location, family, given))
    return events


def _corrupt(raw: str, kind: str) -> str:
    segments = raw.split("\r")
    if kind == "pv1-truncated":
        segments[3] = "PV1|1|I"
    elif kind == "pid-empty-id":
        fields = segments[2].split("|")
        fields[3] = ""
        segments[2] = "|".join(fields)
    elif kind == "evn-bad-time":
        segments[1] = segments[1].rsplit("|", 1)[0] + "|2026-11-05T08:00"
    elif kind == "msh-bad-trigger":
        segments[0] = segments[0].replace("^A0", "^A9").replace("^A11", "^A99")
    return "\r".join(segments)


def build_feed(cfg: FeedConfig, seed: int) -> tuple[PartitionedLog, FeedInfo]:
    rng = random.Random(seed)
    horizon = cfg.days * 86400
    events: list[_Event] = []
    for index in range(cfg.encounters):
        events.extend(_encounter_events(rng, cfg, index, horizon))
    events.sort(key=lambda e: (e.ts, e.patient, e.step))

    info = FeedInfo()
    # Malformed messages: one per patient, never an admit and never a patient's last message,
    # so the patient exists in the truth and has later messages that wait behind the bad one.
    last = {e.patient: i for i, e in enumerate(events)}
    candidates = [i for i, e in enumerate(events) if e.trigger != "A01" and i != last[e.patient]]
    rng.shuffle(candidates)
    corrupt: dict[int, str] = {}
    seen: set[int] = set()
    for i in candidates:
        if len(corrupt) >= cfg.malformed:
            break
        if events[i].patient in seen:
            continue
        seen.add(events[i].patient)
        corrupt[i] = _MALFORMED_KINDS[len(corrupt) % len(_MALFORMED_KINDS)]

    log = PartitionedLog(cfg.partitions)
    arrival = 0.0
    for i, event in enumerate(events):
        # Arrival is fractional within the event's second and never goes back.
        arrival = max(arrival, event.ts + rng.random())
        patient_id = f"P{event.patient + 1:05d}"
        control_id = f"MSG{i + 1:06d}"
        raw = render_adt(
            control_id=control_id,
            trigger=event.trigger,
            patient_id=patient_id,
            family=event.family.upper(),
            given=event.given.upper(),
            location=event.location,
            event_time=cfg.start + timedelta(seconds=event.ts),
        )
        if i in corrupt:
            raw = _corrupt(raw, corrupt[i])
            info.malformed_ids.add(control_id)
            info.malformed_patients.add(patient_id)
        if event.trigger in ("A01", "A02") and event.location.unit == ICU_B:
            info.icu_b_patients.add(patient_id)
        info.trigger_counts[event.trigger] += 1
        log.append(patient_id, control_id, raw, arrival)
    return log, info
