"""Minimal HL7 v2 reader and writer for ADT messages (MSH, EVN, PID and PV1 segments)."""

import re
from dataclasses import dataclass
from datetime import datetime

TRIGGER_EVENTS = ("A01", "A02", "A03", "A08", "A11")
_SEGMENT_BREAK = re.compile(r"\r\n|\r|\n")
_TIME_FORMATS = {14: "%Y%m%d%H%M%S", 12: "%Y%m%d%H%M"}


class ParseError(ValueError):
    """A message that cannot be read. ``field`` is 0 when a whole segment is missing."""

    def __init__(self, segment: str, field: int, reason: str) -> None:
        where = f"{segment}-{field}" if field else segment
        super().__init__(f"{where}: {reason}")
        self.segment = segment
        self.field = field
        self.reason = reason


@dataclass(frozen=True)
class Separators:
    field: str = "|"
    component: str = "^"
    repetition: str = "~"
    escape: str = "\\"
    subcomponent: str = "&"

    @property
    def encoding(self) -> str:
        return self.component + self.repetition + self.escape + self.subcomponent


@dataclass(frozen=True)
class Location:
    unit: str
    room: str
    bed: str


@dataclass(frozen=True)
class AdtMessage:
    control_id: str
    trigger: str
    patient_id: str
    family_name: str
    given_name: str
    location: Location
    event_time: datetime


def unescape(text: str, seps: Separators) -> str:
    """Decode ``\\F\\ \\S\\ \\T\\ \\R\\ \\E\\``. Other escape sequences are kept as written."""
    if seps.escape not in text:
        return text
    table = {
        "F": seps.field,
        "S": seps.component,
        "T": seps.subcomponent,
        "R": seps.repetition,
        "E": seps.escape,
    }
    out: list[str] = []
    i = 0
    while i < len(text):
        char = text[i]
        if char != seps.escape:
            out.append(char)
            i += 1
            continue
        end = text.find(seps.escape, i + 1)
        if end == -1:
            raise ValueError("unterminated escape sequence")
        code = text[i + 1 : end]
        out.append(table.get(code, text[i : end + 1]))
        i = end + 1
    return "".join(out)


def escape_text(text: str, seps: Separators) -> str:
    """The inverse of :func:`unescape` for the five separators."""
    text = text.replace(seps.escape, seps.escape + "E" + seps.escape)
    for code, char in (
        ("F", seps.field),
        ("S", seps.component),
        ("T", seps.subcomponent),
        ("R", seps.repetition),
    ):
        text = text.replace(char, seps.escape + code + seps.escape)
    return text


class _Segment:
    """One segment; ``fields[n]`` is HL7 field n (MSH-1 is the field separator itself)."""

    def __init__(self, name: str, fields: list[str], seps: Separators) -> None:
        self.name = name
        self.fields = fields
        self.seps = seps

    def raw(self, n: int) -> str:
        return self.fields[n] if n < len(self.fields) else ""

    def component(self, n: int, index: int = 0) -> str:
        """Component ``index`` of the first repetition of field ``n``, unescaped."""
        repetition = self.raw(n).split(self.seps.repetition)[0]
        parts = repetition.split(self.seps.component)
        value = parts[index] if index < len(parts) else ""
        try:
            return unescape(value, self.seps)
        except ValueError:
            raise ParseError(self.name, n, "unterminated escape sequence") from None


def _parse_time(raw: str) -> datetime:
    fmt = _TIME_FORMATS.get(len(raw))
    if fmt is None or not raw.isdigit():
        raise ParseError("EVN", 2, f"invalid timestamp {raw!r}")
    try:
        return datetime.strptime(raw, fmt)
    except ValueError:
        raise ParseError("EVN", 2, f"invalid timestamp {raw!r}") from None


def parse_adt(text: str) -> AdtMessage:
    lines = [line for line in _SEGMENT_BREAK.split(text) if line.strip()]
    if not lines or not lines[0].startswith("MSH") or len(lines[0]) < 9:
        raise ParseError("MSH", 0, "message must start with an MSH segment")
    field_sep = lines[0][3]
    msh_parts = lines[0].split(field_sep)
    encoding = msh_parts[1]
    if len(encoding) < 4:
        raise ParseError("MSH", 2, "encoding characters must list four separators")
    seps = Separators(field_sep, encoding[0], encoding[1], encoding[2], encoding[3])

    segments: dict[str, _Segment] = {
        "MSH": _Segment("MSH", ["MSH", field_sep, *msh_parts[1:]], seps)
    }
    for line in lines[1:]:
        fields = line.split(field_sep)
        segments.setdefault(fields[0], _Segment(fields[0], fields, seps))
    for name in ("EVN", "PID", "PV1"):
        if name not in segments:
            raise ParseError(name, 0, "segment missing")

    msh, evn, pid, pv1 = (segments[name] for name in ("MSH", "EVN", "PID", "PV1"))

    if msh.component(9, 0) != "ADT":
        raise ParseError("MSH", 9, "not an ADT message")
    trigger = msh.component(9, 1)
    if trigger not in TRIGGER_EVENTS:
        raise ParseError("MSH", 9, f"unsupported trigger event {trigger!r}")
    control_id = msh.component(10)
    if not control_id:
        raise ParseError("MSH", 10, "message control id is empty")
    event_time = _parse_time(evn.raw(2))
    patient_id = pid.component(3, 0)
    if not patient_id:
        raise ParseError("PID", 3, "patient identifier is empty")
    unit = pv1.component(3, 0)
    if not unit:
        raise ParseError("PV1", 3, "assigned location has no unit")

    return AdtMessage(
        control_id=control_id,
        trigger=trigger,
        patient_id=patient_id,
        family_name=pid.component(5, 0),
        given_name=pid.component(5, 1),
        location=Location(unit, pv1.component(3, 1), pv1.component(3, 2)),
        event_time=event_time,
    )


def render_adt(
    *,
    control_id: str,
    trigger: str,
    patient_id: str,
    family: str,
    given: str,
    location: Location,
    event_time: datetime,
    seps: Separators | None = None,
) -> str:
    """Write an ADT message with one segment per line break (carriage return)."""
    seps = seps or Separators()
    f, c = seps.field, seps.component

    def esc(value: str) -> str:
        return escape_text(value, seps)

    stamp = event_time.strftime("%Y%m%d%H%M%S")
    segments = [
        f.join(
            [
                "MSH",
                seps.encoding,
                "EHR",
                "GENERAL",
                "BEDS",
                "GENERAL",
                stamp,
                "",
                f"ADT{c}{trigger}",
                esc(control_id),
                "P",
                "2.5",
            ]
        ),
        f.join(["EVN", trigger, stamp]),
        f.join(
            [
                "PID",
                "1",
                "",
                f"{esc(patient_id)}{c}{c}{c}GENERAL{c}MR",
                "",
                f"{esc(family)}{c}{esc(given)}",
            ]
        ),
        f.join(
            ["PV1", "1", "I", c.join([esc(location.unit), esc(location.room), esc(location.bed)])]
        ),
    ]
    return "\r".join(segments)
